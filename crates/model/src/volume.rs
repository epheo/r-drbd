//! Volume: one block device, local or DRBD replicated.
//!
//! Name = CSI volume id (pvc-<uuid>), which is also the LV name and the
//! DRBD resource name on every node; the controller rejects names outside
//! keys::NAME_PATTERN (a CEL rule on metadata.name blows the cost budget).

use std::collections::BTreeMap;

use kube::{CustomResource, KubeSchema};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;

#[derive(CustomResource, KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[kube(
    group = "r-drbd.io",
    version = "v1alpha1",
    kind = "Volume",
    plural = "volumes",
    status = "VolumeStatus",
    derive = "PartialEq",
    printcolumn = r#"{"name":"Size","type":"integer","jsonPath":".spec.sizeBytes"}"#,
    printcolumn = r#"{"name":"Replicas","type":"integer","jsonPath":".spec.replicas"}"#,
    printcolumn = r#"{"name":"Tier","type":"string","jsonPath":".spec.tier"}"#,
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Nodes","type":"string","jsonPath":".status.nodes"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = Rule::new("!has(oldSelf.assignment) || has(self.assignment)").message("assignment cannot be removed"))]
#[x_kube(validation = Rule::new("self.accessMode != 'ReadWriteMany' || self.replicas >= 2").message("ReadWriteMany needs replicas >= 2"))]
#[x_kube(validation = Rule::new("!has(self.pool) || self.replicas == 1").message("a pool pin needs replicas 1"))]
// has() on both sides: a field-level `self == oldSelf` never runs on an
// add or a removal.
#[x_kube(validation = Rule::new("has(self.source) == has(oldSelf.source) && (!has(self.source) || self.source == oldSelf.source)").message("source is immutable"))]
#[x_kube(validation = Rule::new("!has(oldSelf.assignment) || oldSelf.assignment.replicas.all(o, o.role != 'diskful' || self.assignment.replicas.exists(n, n.node == o.node) || o.node in self.evict)").message("a diskful replica leaves the assignment only through evict"))]
pub struct VolumeSpec {
    /// Usable size as the CSI caller sees it; the LV is larger by the DRBD metadata.
    #[schemars(range(min = 1))]
    #[x_kube(validation = Rule::new("self >= oldSelf").message("sizeBytes cannot shrink"))]
    pub size_bytes: u64,
    /// 1 is a plain LV with no DRBD; 2 or 3 are DRBD with quorum and, for 2, a tiebreaker.
    #[serde(default = "default_replicas")]
    #[schemars(range(min = 1, max = 3))]
    #[x_kube(validation = Rule::new("self == oldSelf").message("replicas is immutable"))]
    pub replicas: u32,
    #[schemars(length(min = 1, max = 63))]
    #[x_kube(validation = Rule::new("self == oldSelf").message("tier is immutable"))]
    pub tier: String,
    /// Placement pins, read at placement and by every evict move. pool
    /// holds every diskful replica, node one of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 253))]
    pub pool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 253))]
    pub node: Option<String>,
    /// ReadWriteMany lets more than one node open the device at once (two
    /// DRBD Primaries, block mode only, replicas 2 or 3); the default allows
    /// one attachment at a time.
    #[serde(default)]
    #[x_kube(validation = Rule::new("self == oldSelf").message("accessMode is immutable"))]
    pub access_mode: AccessMode,
    /// Nodes that must see the device (ControllerPublish). A node without a
    /// replica gets a diskless one appended to the assignment.
    #[serde(default)]
    #[x_kube(merge_strategy = ListMerge::Set)]
    pub attachments: Vec<String>,
    /// Nodes whose replica must be placed elsewhere (a dead or retired
    /// node). The controller makes one move per pass, for the first node
    /// by name that can act. Every move needs no split brain, unless this
    /// node is the side that lost, no Snapshot in Suspending or Taking, and the
    /// replica neither attached nor in use, unless the node's Node object is
    /// gone. A diskful move also needs replicas above 1, status.initializedAt
    /// set unless the node is not the initial one, another UpToDate replica
    /// with quorum from a fresh agent, every other reachable diskful replica
    /// UpToDate, and no pin to the evicted node. A node listed here never receives a
    /// diskless entry either. A node leaves the list once it holds no entry
    /// and no attachment. The replaced node keeps its LV as an orphan.
    #[serde(default)]
    #[x_kube(merge_strategy = ListMerge::Set)]
    // Bounded: the assignment rule above walks it and fits the CRD cost
    // budget only with these bounds.
    #[schemars(length(max = 32), inner(length(max = 253)))]
    pub evict: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<VolumeSource>,
    /// Split-brain resolution: every diskful replica except the
    /// survivor is discarded and resynced from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolve: Option<Resolve>,
    /// Written once by the controller; only diskless entries come and go
    /// with attachments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<Assignment>,
}

fn default_replicas() -> u32 {
    1
}

/// CSI access modes collapse to two: every SINGLE_NODE_* mode is
/// ReadWriteOnce, every MULTI_NODE_* mode is ReadWriteMany.
#[derive(JsonSchema, Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AccessMode {
    #[default]
    ReadWriteOnce,
    ReadWriteMany,
}

#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct VolumeSource {
    /// Name of a Ready Snapshot; the new volume is a writable thin snapshot of it.
    #[schemars(length(min = 1, max = 253))]
    pub snapshot: String,
    /// The Snapshot's uid, read live at CreateVolume. A Snapshot of that
    /// name with another uid, or a source without one, restores nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 36))]
    pub snapshot_uid: Option<String>,
}

impl VolumeSource {
    /// `snap` is this source: same name and the recorded uid.
    pub fn is(&self, snap: &crate::Snapshot) -> bool {
        self.snapshot == kube::ResourceExt::name_any(snap)
            && self.snapshot_uid.is_some()
            && self.snapshot_uid == snap.metadata.uid
    }
}

#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Resolve {
    /// Node whose data wins.
    #[schemars(length(min = 1, max = 253))]
    pub survivor: String,
}

#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = Rule::new("has(self.minor) == has(oldSelf.minor) && (!has(self.minor) || self.minor == oldSelf.minor)").message("minor is immutable"))]
#[x_kube(validation = Rule::new("has(self.secret) == has(oldSelf.secret) && (!has(self.secret) || self.secret == oldSelf.secret)").message("secret is immutable"))]
#[x_kube(validation = Rule::new("has(self.initialUpToDateNode) == has(oldSelf.initialUpToDateNode) && (!has(self.initialUpToDateNode) || self.initialUpToDateNode == oldSelf.initialUpToDateNode)").message("initialUpToDateNode is immutable"))]
pub struct Assignment {
    #[schemars(length(max = 32))]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["node".into()]))]
    #[x_kube(validation = Rule::new("self.all(x, self.exists_one(y, y.nodeId == x.nodeId))").message("nodeId must be unique"))]
    pub replicas: Vec<AssignedReplica>,
    /// DRBD minor, cluster wide unique, same on every node; absent for replicas 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minor: Option<u32>,
    /// Shared secret, 32 random bytes in Base64; absent for replicas 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 64))]
    pub secret: Option<String>,
    /// The node that makes the first data current: it starts the volume
    /// without a sync, or, for a restore, is the sync source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 253))]
    pub initial_up_to_date_node: Option<String>,
}

/// Old and new entries correlate by node through the list map. A
/// tiebreaker or diskless entry may become diskful (an evict move); a
/// diskful one never changes.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = Rule::new("self.nodeId == oldSelf.nodeId").message("nodeId is immutable"))]
#[x_kube(validation = Rule::new("has(self.port) == has(oldSelf.port) && (!has(self.port) || self.port == oldSelf.port)").message("port is immutable"))]
#[x_kube(validation = Rule::new("oldSelf.role != 'diskful' || (self.role == 'diskful' && has(self.pool) == has(oldSelf.pool) && (!has(self.pool) || self.pool == oldSelf.pool))").message("a diskful replica keeps its role and pool"))]
pub struct AssignedReplica {
    #[schemars(length(min = 1, max = 253))]
    pub node: String,
    /// Pool holding the LV; absent for diskless and tiebreaker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 253))]
    pub pool: Option<String>,
    /// DRBD node id, 0 to 31, unique within the volume.
    #[schemars(range(max = 31))]
    pub node_id: u8,
    /// DRBD listen port on this node; absent for replicas 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// The Node's InternalIP, its DRBD address. Follows the Node while that
    /// exists and stays once it is deleted: the peers of a dead node still
    /// need its connection in their DRBD configuration, where it counts
    /// for quorum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 45))]
    pub address: Option<String>,
    pub role: Role,
}

#[derive(JsonSchema, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Diskful,
    Diskless,
    Tiebreaker,
}

#[derive(JsonSchema, Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VolumePhase {
    /// No assignment yet.
    #[default]
    Pending,
    /// Assigned; waiting for every replica to be present and in sync.
    Provisioning,
    Ready,
    /// Usable, but a replica is missing, out of date or unknown.
    Degraded,
    /// Cannot proceed as specified: an invalid name, no free minor, port
    /// or node id, an LV name too long for the VG, or a restore that cannot
    /// proceed. A lack of capacity is Pending with reason Insufficient.
    Failed,
    Deleting,
}

impl Volume {
    /// The Pools of `node` recorded in status.oldCopies.
    pub fn old_copy_pools(&self, node: &str) -> &[String] {
        self.status
            .iter()
            .flat_map(|s| &s.old_copies)
            .find(|c| c.node == node)
            .map_or(&[], |c| c.pools.as_slice())
    }

    /// The snapshot this volume restores from while it has not made its
    /// first data (no initializedAt). Until then every diskful replica
    /// restores from its own copy, and the Snapshot must stay.
    pub fn restoring(&self) -> Option<&VolumeSource> {
        let src = self.spec.source.as_ref()?;
        let initialized = self
            .status
            .as_ref()
            .is_some_and(|st| st.initialized_at.is_some());
        (!initialized).then_some(src)
    }
}

#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
// The agents restore from a snapshot again, or format, by their absence.
#[x_kube(validation = Rule::new("!has(oldSelf.initializedAt) || (has(self.initializedAt) && self.initializedAt == oldSelf.initializedAt)").message("initializedAt is set once"))]
#[x_kube(validation = Rule::new("!has(oldSelf.fileSystem) || (has(self.fileSystem) && self.fileSystem == oldSelf.fileSystem)").message("fileSystem is set once"))]
pub struct VolumeStatus {
    #[serde(default)]
    pub phase: VolumePhase,
    #[serde(default)]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["type".into()]))]
    pub conditions: Vec<Condition>,
    /// Net size every replica currently provides (after a resize, the old size until all grew).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usable_bytes: Option<u64>,
    /// Node where DRBD is Primary, or where the LV is open for replicas 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary: Option<String>,
    /// One entry per node, written by that node's agent.
    #[serde(default)]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["node".into()]))]
    pub replicas: Vec<ReplicaStatus>,
    /// Comma separated diskful nodes, for kubectl.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodes: Option<String>,
    /// Set by the controller the first time the volume is Ready (every
    /// diskful replica UpToDate and connected), which is before any consumer
    /// could write. From then on a replica created on any node (a lost LV, a
    /// node from spec.evict) gets just-created DRBD metadata and a full sync
    /// from its peers; the initial-node start-up never runs again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initialized_at: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::Time>,
    /// File system the node plugin created (or inherited from a snapshot),
    /// written before the first mount. An XFS signature without this
    /// marker is adopted, never formatted, unless it still carries the
    /// mkfs-time label, which proves a format that was cut short.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 16))]
    pub file_system: Option<String>,
    /// Nodes in spec.attachments the controller could not give a diskless
    /// replica, as of observedGeneration. An entry goes once its node has
    /// a replica or leaves spec.attachments.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["node".into()]))]
    pub attachment_errors: Vec<AttachmentError>,
    /// Diskful pairs in split brain, from both sides reporting StandAlone
    /// until both are Connected or one leaves the assignment. The agents
    /// connect no such pair without spec.resolve.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub split_pairs: Vec<SplitPair>,
    /// Nodes that keep an LV of this volume from a replica that left them,
    /// written by their agents. Deleting the volume removes those LVs too,
    /// and waits for it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["node".into()]))]
    pub old_copies: Vec<OldCopy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
}

#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OldCopy {
    #[schemars(length(min = 1, max = 253))]
    pub node: String,
    /// Pools of the node with such an LV.
    pub pools: Vec<String>,
}

/// Two diskful nodes whose data diverged, names in order.
#[derive(
    KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash,
)]
pub struct SplitPair {
    #[schemars(length(min = 1, max = 253))]
    pub a: String,
    #[schemars(length(min = 1, max = 253))]
    pub b: String,
}

impl SplitPair {
    pub fn new(x: &str, y: &str) -> Self {
        let (a, b) = if x <= y { (x, y) } else { (y, x) };
        Self {
            a: a.to_owned(),
            b: b.to_owned(),
        }
    }

    /// The other side, if `node` is one.
    pub fn peer_of(&self, node: &str) -> Option<&str> {
        if self.a == node {
            Some(&self.b)
        } else {
            (self.b == node).then_some(self.a.as_str())
        }
    }
}

/// An attached node without a diskless replica, and why.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AttachmentError {
    #[schemars(length(min = 1, max = 253))]
    pub node: String,
    pub reason: AttachmentErrorReason,
    #[schemars(length(max = 1024))]
    pub message: String,
}

#[derive(JsonSchema, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentErrorReason {
    /// Every DRBD port of the node is taken.
    NoPort,
    /// Every DRBD node id of the volume is taken.
    TooManyPeers,
    /// The agent has not removed the replica evicted from the node yet.
    Departing,
}

/// What one agent sees of its replica. `observed_generation` is the spec
/// generation the agent last applied; the controller gates resize and
/// delete on it.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ReplicaStatus {
    pub node: String,
    /// LV exists and, for DRBD, the resource is configured.
    #[serde(default)]
    pub present: bool,
    /// DRBD disk state (UpToDate, Inconsistent, Diskless, ...); "UpToDate" for replicas 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_state: Option<String>,
    /// Whole percent while SyncTarget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_percent: Option<u32>,
    /// Peer node name to connection state.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub peers: BTreeMap<String, String>,
    /// Primary or opened.
    #[serde(default)]
    pub in_use: bool,
    /// DRBD quorum as this replica sees it; absent for replicas 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quorum: Option<bool>,
    /// /dev/drbd<minor>, or the LV path for replicas 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_path: Option<String>,
    /// LV size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocated_bytes: Option<u64>,
    /// Net size of the device as seen on this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// The source Snapshot this replica's backing LV was restored from,
    /// while that Snapshot exists. The initial node starts a restore
    /// without a sync only when every diskful replica reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 253))]
    pub restored_from: Option<String>,
    /// Peers whose DRBD connection has stayed out of Connected for a while,
    /// with what a TCP connect to their DRBD port found.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 32))]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["node".into()]))]
    pub unreachable_peers: Vec<PeerProbe>,
}

/// One stuck connection seen from the reporting replica.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PeerProbe {
    #[schemars(length(min = 1, max = 253))]
    pub node: String,
    /// The peer's DRBD address and port, as probed.
    #[schemars(length(max = 45))]
    pub address: String,
    pub port: u16,
    /// When this agent saw the connection leave Connected.
    pub since: k8s_openapi::apimachinery::pkg::apis::meta::v1::Time,
    pub result: ProbeResult,
    pub probed_at: k8s_openapi::apimachinery::pkg::apis::meta::v1::Time,
    /// The OS error of a Failed probe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 256))]
    pub error: Option<String>,
    /// The peer agent run (its Lease acquireTime) the prober saw; a result
    /// counts only while that run holds the Lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_run: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::Time>,
}

/// What a TCP connect to a peer's DRBD port found.
#[derive(JsonSchema, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeResult {
    /// Connection refused: nothing listens, or a firewall answers with a reset.
    Refused,
    /// ICMP unreachable or prohibited, or a local filter: a firewall.
    Filtered,
    /// No answer: packets dropped on the way.
    TimedOut,
    /// The port takes TCP; DRBD fails above it.
    Accepted,
    Failed,
}
