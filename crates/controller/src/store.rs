//! One reflector per kind and a change counter waiters block on.

use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::MicroTime;
use kube::runtime::reflector::{self, ObjectRef, Store, store::Writer};
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Client, Resource, ResourceExt};
use model::{Pool, Snapshot, Volume};
use serde::de::DeserializeOwned;
use tokio::sync::watch;
use tracing::warn;

use crate::Error;

#[derive(Clone)]
pub struct Stores {
    pub pools: Store<Pool>,
    pub volumes: Store<Volume>,
    pub snapshots: Store<Snapshot>,
    pub nodes: Store<Node>,
    /// Agent heartbeat Leases of the product namespace, by label.
    pub leases: Store<Lease>,
    /// Per agent Lease name: when this process last saw its renewTime
    /// change. Staleness is judged on this clock, as leader.rs does, so
    /// clock skew between nodes cannot mark a live agent unreachable.
    renewals: Arc<Mutex<HashMap<String, Instant>>>,
    lease_stale: Duration,
    changed: watch::Receiver<u64>,
}

impl std::fmt::Debug for Stores {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stores")
            .field("pools", &self.pools.len())
            .field("volumes", &self.volumes.len())
            .field("snapshots", &self.snapshots.len())
            .field("nodes", &self.nodes.len())
            .field("leases", &self.leases.len())
            .finish_non_exhaustive()
    }
}

impl Stores {
    /// A receiver that wakes on every applied or deleted object of any kind.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.clone()
    }

    pub async fn wait_ready(&self) -> Result<(), Error> {
        let dropped = |_| Error::WatchEnded("reflector writer");
        self.pools.wait_until_ready().await.map_err(dropped)?;
        self.volumes.wait_until_ready().await.map_err(dropped)?;
        self.snapshots.wait_until_ready().await.map_err(dropped)?;
        self.nodes.wait_until_ready().await.map_err(dropped)?;
        self.leases.wait_until_ready().await.map_err(dropped)?;
        Ok(())
    }

    pub fn pool(&self, name: &str) -> Option<Arc<Pool>> {
        self.pools.get(&ObjectRef::new(name))
    }

    pub fn volume(&self, name: &str) -> Option<Arc<Volume>> {
        self.volumes.get(&ObjectRef::new(name))
    }

    pub fn snapshot(&self, name: &str) -> Option<Arc<Snapshot>> {
        self.snapshots.get(&ObjectRef::new(name))
    }

    pub fn node(&self, name: &str) -> Option<Arc<Node>> {
        self.nodes.get(&ObjectRef::new(name))
    }

    /// When this process last saw the node's agent Lease renewTime change.
    pub fn agent_renewed_at(&self, node: &str) -> Option<Instant> {
        lock(&self.renewals)
            .get(&model::keys::agent_lease_name(node))
            .copied()
    }

    /// The node's agent renewed its Lease within the stale window, as seen
    /// from here; false without a Lease.
    pub fn agent_fresh(&self, node: &str) -> bool {
        lock(&self.renewals)
            .get(&model::keys::agent_lease_name(node))
            .is_some_and(|t| t.elapsed() < self.lease_stale)
    }

    /// Time until the first fresh agent Lease goes stale, so the pass that
    /// marks its node unreachable runs without waiting for an event.
    pub fn next_lease_expiry(&self) -> Option<Duration> {
        lock(&self.renewals)
            .values()
            .filter_map(|t| self.lease_stale.checked_sub(t.elapsed()))
            .filter(|d| !d.is_zero())
            .min()
            .map(|d| d + Duration::from_millis(100))
    }

    /// Names of the Ready nodes, sorted for binary search. Reporting only:
    /// placement uses `live_nodes`.
    pub fn ready_nodes(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .nodes
            .state()
            .iter()
            .filter(|n| node_ready(n))
            .map(|n| n.name_any())
            .collect();
        out.sort();
        out
    }

    /// Nodes placement may use: Ready, with a fresh agent; sorted.
    pub fn live_nodes(&self) -> Vec<String> {
        let mut out = self.ready_nodes();
        out.retain(|n| self.agent_fresh(n));
        out
    }

    pub fn cordoned(&self, node: &str) -> bool {
        self.node(node).is_some_and(|n| cordoned(&n))
    }

    /// Objects sorted by name, so passes and allocation are deterministic.
    pub fn sorted<K>(store: &Store<K>) -> Vec<Arc<K>>
    where
        K: Resource + Clone + 'static,
        K::DynamicType: Eq + Hash + Clone,
    {
        let mut all = store.state();
        all.sort_by_key(|o| o.name_any());
        all
    }
}

/// The first InternalIP, the node's DRBD address.
pub fn internal_ip(node: &Node) -> Option<std::net::IpAddr> {
    node.status
        .as_ref()?
        .addresses
        .as_ref()?
        .iter()
        .filter(|a| a.type_ == "InternalIP")
        .find_map(|a| a.address.parse().ok())
}

fn cordoned(node: &Node) -> bool {
    node.spec
        .as_ref()
        .and_then(|s| s.unschedulable)
        .unwrap_or(false)
}

/// Node Ready condition is True.
pub fn node_ready(node: &Node) -> bool {
    node.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .is_some_and(|c| c.iter().any(|c| c.type_ == "Ready" && c.status == "True"))
}

/// Agent Lease staleness threshold.
pub const LEASE_STALE: Duration = Duration::from_secs(model::keys::LEASE_STALE_SECS);

/// A poisoned lock only means a panic elsewhere; the map stays usable.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// For `drive`: every update of the kind wakes the passes.
fn any<K>() -> Option<fn(&K) -> bool> {
    None
}

/// Starts the five reflectors; the future only resolves when one of them
/// ends for good. Leases are watched in `namespace` only; an agent whose
/// renewTime did not change for `lease_stale` counts as unreachable.
pub fn start(
    client: Client,
    namespace: &str,
    lease_stale: Duration,
) -> (Stores, impl Future<Output = Error> + Send + use<>) {
    let (tx, rx) = watch::channel(0_u64);
    let tx = Arc::new(tx);
    let (pools, pw) = reflector::store();
    let (volumes, vw) = reflector::store();
    let (snapshots, sw) = reflector::store();
    let (nodes, nw) = reflector::store();
    let (leases, lw) = reflector::store();
    let stores = Stores {
        pools,
        volumes,
        snapshots,
        nodes,
        leases,
        renewals: Arc::default(),
        lease_stale,
        changed: rx,
    };
    let renewals = stores.renewals.clone();
    let lease_api = Api::<Lease>::namespaced(client.clone(), namespace);
    let fut = {
        let tx1 = tx.clone();
        let tx2 = tx.clone();
        let tx3 = tx.clone();
        let tx4 = tx.clone();
        let c = client;
        async move {
            tokio::select! {
                e = drive(Api::<Pool>::all(c.clone()), pw, tx1, "pools", |_| {}, any()) => e,
                e = drive(Api::<Volume>::all(c.clone()), vw, tx2, "volumes", |_| {}, any()) => e,
                e = drive(Api::<Snapshot>::all(c.clone()), sw, tx3, "snapshots", |_| {}, any()) => e,
                e = drive(Api::<Node>::all(c), nw, tx4, "nodes", slim_node, Some(node_facts)) => e,
                e = drive_leases(lease_api, lw, tx, renewals, lease_stale) => e,
            }
        }
    };
    (stores, fut)
}

/// Images and the other bulk no pass reads are dropped to keep the cache small.
fn slim_node(node: &mut Node) {
    if let Some(status) = node.status.as_mut() {
        status.images = None;
        status.volumes_attached = None;
        status.volumes_in_use = None;
        status.node_info = None;
    }
}

/// What a Node update must change to wake the passes.
type NodeFacts = (bool, bool, Option<std::net::IpAddr>);

fn node_facts(node: &Node) -> NodeFacts {
    (node_ready(node), cordoned(node), internal_ip(node))
}

/// `watched`: an update wakes the passes only when it changes this value;
/// None wakes on every update. Adds and deletes always wake.
async fn drive<K, V>(
    api: Api<K>,
    writer: Writer<K>,
    tx: Arc<watch::Sender<u64>>,
    kind: &'static str,
    slim: fn(&mut K),
    watched: Option<fn(&K) -> V>,
) -> Error
where
    V: PartialEq + Clone + Send,
    K: Resource + Clone + DeserializeOwned + Debug + Send + Sync + 'static,
    K::DynamicType: Default + Eq + Hash + Clone + Send + Sync,
{
    let stream = watcher(api, watcher::Config::default())
        .default_backoff()
        .modify(move |o: &mut K| {
            o.managed_fields_mut().clear();
            slim(o);
        })
        .reflect(writer);
    let mut stream = std::pin::pin!(stream);
    let mut last: HashMap<String, V> = HashMap::new();
    while let Some(event) = stream.next().await {
        match event {
            Ok(event) => {
                if wakes(&mut last, watched, &event) {
                    tx.send_modify(|n| *n = n.wrapping_add(1));
                }
            }
            Err(e) => warn!(kind, error = %e, "watch error; backing off"),
        }
    }
    Error::WatchEnded(kind)
}

/// Whether a watch event wakes the passes; `last` holds the watched value
/// per object.
fn wakes<K: Resource, V: PartialEq + Clone>(
    last: &mut HashMap<String, V>,
    watched: Option<fn(&K) -> V>,
    event: &watcher::Event<K>,
) -> bool {
    match event {
        // A relist wakes at InitDone; cleared so an object deleted
        // meanwhile counts as new when it comes back.
        watcher::Event::Init => {
            last.clear();
            false
        }
        watcher::Event::InitApply(o) => {
            if let Some(f) = watched {
                last.insert(o.name_any(), f(o));
            }
            false
        }
        watcher::Event::Apply(o) => watched.is_none_or(|f| {
            let now = f(o);
            last.insert(o.name_any(), now.clone()) != Some(now)
        }),
        watcher::Event::Delete(o) => {
            last.remove(&o.name_any());
            true
        }
        watcher::Event::InitDone => true,
    }
}

fn wall_stale(renew: Option<&MicroTime>, stale: Duration) -> bool {
    renew.is_none_or(|r| {
        Duration::try_from(k8s_openapi::jiff::Timestamp::now().duration_since(r.0))
            .is_ok_and(|d| d >= stale)
    })
}

/// Renewals arrive every few seconds per node; only a change of freshness
/// wakes the reconcilers, and expiry is a timer of the reconcile pass.
async fn drive_leases(
    api: Api<Lease>,
    writer: Writer<Lease>,
    tx: Arc<watch::Sender<u64>>,
    renewals: Arc<Mutex<HashMap<String, Instant>>>,
    stale: Duration,
) -> Error {
    type Seen = HashMap<String, (Option<MicroTime>, Instant)>;
    type Listed = Vec<(String, Option<MicroTime>)>;
    let selector = format!("{}=true", model::keys::AGENT_LEASE_LABEL);
    let stream = watcher(api, watcher::Config::default().labels(&selector))
        .default_backoff()
        .modify(|o: &mut Lease| o.managed_fields_mut().clear())
        .reflect(writer);
    let mut stream = std::pin::pin!(stream);
    let mut seen: Seen = HashMap::new();
    // A relist keeps the observation of Leases whose renewTime it did not
    // change; the others start at InitDone.
    let mut relist: Option<(Seen, Listed)> = None;
    let renew_of = |l: &Lease| l.spec.as_ref().and_then(|s| s.renew_time.clone());
    while let Some(event) = stream.next().await {
        let now = Instant::now();
        let wake = match event {
            Ok(watcher::Event::Init) => {
                // A failed list page starts a second Init: keep the
                // observations the first one took.
                let (_, listed) =
                    relist.get_or_insert_with(|| (std::mem::take(&mut seen), Vec::new()));
                listed.clear();
                false
            }
            Ok(watcher::Event::InitApply(l)) => {
                if let Some((_, listed)) = relist.as_mut() {
                    listed.push((l.name_any(), renew_of(&l)));
                }
                false
            }
            Ok(watcher::Event::InitDone) => {
                let (old, listed) = relist.take().unwrap_or_default();
                for (name, renew) in listed {
                    let at = match old.get(&name) {
                        Some((r, at)) if *r == renew => *at,
                        // Nothing observed yet (a new leader): a renewTime
                        // already stale by the wall clock starts stale, so a
                        // long-dead agent does not look alive for a window.
                        None if wall_stale(renew.as_ref(), stale) => {
                            now.checked_sub(stale).unwrap_or(now)
                        }
                        _ => now,
                    };
                    seen.insert(name, (renew, at));
                }
                *lock(&renewals) = seen.iter().map(|(n, (_, at))| (n.clone(), *at)).collect();
                true
            }
            Ok(watcher::Event::Apply(l)) => {
                let name = l.name_any();
                let renew = renew_of(&l);
                match seen.get(&name) {
                    Some((r, _)) if *r == renew => false,
                    previous => {
                        let was_fresh = previous.is_some_and(|(_, at)| at.elapsed() < stale);
                        seen.insert(name.clone(), (renew, now));
                        lock(&renewals).insert(name, now);
                        !was_fresh
                    }
                }
            }
            Ok(watcher::Event::Delete(l)) => {
                let name = l.name_any();
                lock(&renewals).remove(&name);
                seen.remove(&name).is_some()
            }
            Err(e) => {
                warn!(kind = "leases", error = %e, "watch error; backing off");
                false
            }
        };
        if wake {
            tx.send_modify(|n| *n = n.wrapping_add(1));
        }
    }
    Error::WatchEnded("leases")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, ready: &str, label: &str) -> Node {
        serde_json::from_value(serde_json::json!({
            "metadata": { "name": name, "labels": { "x": label } },
            "status": { "conditions": [{ "type": "Ready", "status": ready }] },
        }))
        .expect("node")
    }

    #[test]
    fn a_node_wakes_only_on_the_facts_passes_read() {
        use watcher::Event::{Apply, Delete, Init, InitApply, InitDone};
        let mut last = HashMap::new();
        let w = Some(node_facts as fn(&Node) -> NodeFacts);
        let mut wakes = |e: watcher::Event<Node>| wakes(&mut last, w, &e);
        assert!(!wakes(Init));
        assert!(!wakes(InitApply(node("n1", "True", "a"))));
        assert!(wakes(InitDone));
        assert!(!wakes(Apply(node("n1", "True", "b"))), "label churn");
        assert!(wakes(Apply(node("n1", "False", "b"))));
        let mut off = node("n1", "False", "b");
        off.spec.get_or_insert_default().unschedulable = Some(true);
        assert!(wakes(Apply(off)), "cordoned");
        assert!(wakes(Apply(node("n1", "False", "b"))), "uncordoned");
        let mut moved = node("n1", "False", "b");
        moved.status.get_or_insert_default().addresses = Some(vec![
            serde_json::from_value(serde_json::json!({
                "type": "InternalIP", "address": "10.0.0.9",
            }))
            .expect("address"),
        ]);
        assert!(wakes(Apply(moved)), "new address");
        assert!(wakes(Apply(node("n1", "False", "b"))), "address gone");
        assert!(wakes(Apply(node("n2", "False", "a"))), "new node");
        assert!(wakes(Delete(node("n2", "False", "a"))));
        assert!(wakes(Apply(node("n2", "False", "a"))), "back after delete");
        // n2 went away during a relist: its return is new again.
        assert!(!wakes(Init));
        assert!(!wakes(InitApply(node("n1", "False", "a"))));
        assert!(wakes(InitDone));
        assert!(wakes(Apply(node("n2", "False", "a"))));
        // Unwatched kinds wake on every update.
        let mut last = HashMap::new();
        assert!(super::wakes::<Node, bool>(
            &mut last,
            None,
            &Apply(node("n1", "True", "a"))
        ));
        assert!(super::wakes::<Node, bool>(
            &mut last,
            None,
            &Apply(node("n1", "True", "a"))
        ));
    }
}
