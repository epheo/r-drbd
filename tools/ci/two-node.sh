#!/usr/bin/env bash
# r-drbd across VMs of the CI disk: node1 the control plane, node2 a
# worker, both with a spare disk; NODES=3 adds node3, a worker without one
# that only holds tiebreakers. The PR's image and deploy/base, one Pool
# built from a blank disk, one on a VG made by hand, then smoke checks of
# what one host cannot show. Each wait is bounded; on failure the cluster
# state, the r-drbd logs and every node's journal land in $WORKDIR/logs.
# AWAIT_IMAGE=1: the archive comes from this run's image job, after the boot.
# Usage: two-node.sh DISK_DIR IMAGE_ARCHIVE
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
DISK=$(realpath "$1")
image=$(realpath -m "$2")
WORKDIR=$(realpath -m "${WORKDIR:-$(mktemp -d)}")
NODES=${NODES:-2}
mkdir -p "$WORKDIR"
# shellcheck source=vm.sh
. "$here/vm.sh"

NS=r-drbd-ci
SYS=r-drbd-system
VMS=$(seq 1 "$NODES")
k() { kubectl --kubeconfig "$WORKDIR/kubeconfig" "$@"; }
kn() { k -n "$NS" "$@"; }

# Host memory and each VM's resident size, every 10 s.
mem_watch() {
    local n pid
    while sleep 10; do
        printf '%s host_used_mib=%s' "$(date +%T)" "$(free -m | awk '/^Mem:/ {print $3}')"
        for n in $VMS; do
            pid=$(sudo cat "$WORKDIR/qemu$n.pid" 2>/dev/null) || continue
            printf ' vm%s_rss_mib=%s' "$n" "$(($(ps -o rss= -p "$pid" || echo 0) / 1024))"
        done
        echo
    done >> "$WORKDIR/logs/memory.log"
}

mem_peaks() {
    awk '{for (i = 2; i <= NF; i++) {split($i, kv, "="); if (kv[2] > max[kv[1]]) max[kv[1]] = kv[2]}}
        END {for (f in max) printf "peak %s %s\n", f, max[f]}' "$WORKDIR/logs/memory.log" | sort
    local n
    for n in $VMS; do echo "node$n: $(vm "$n" free -m | awk '/^Mem:/ {print "guest used " $3 " of " $2 " MiB"}')"; done
}

diagnostics() {
    {
        k get nodes -o wide
        k get pools.r-drbd.io,volumes.r-drbd.io,snapshots.r-drbd.io -o yaml
        k get pv,volumesnapshotcontents
        kn get pvc,volumesnapshots,pods -o wide
        k get events -A --sort-by=.lastTimestamp | tail -80
    } > "$WORKDIR/logs/cluster.log" 2>&1 || true
    k -n "$SYS" logs --all-containers --prefix --timestamps -l 'app in (r-drbd-agent, r-drbd-controller)' \
        --tail=-1 --max-log-requests=20 > "$WORKDIR/logs/r-drbd.log" 2>&1 || true
    local p
    for p in $(kn get pods -o name 2>/dev/null); do
        kn logs "$p" > "$WORKDIR/logs/pod-${p#pod/}.log" 2>&1 || true
    done
    # shellcheck disable=SC2086
    vm_logs $VMS
}

cleanup() {
    local rc=$?
    kill "${MEM_PID:-}" 2>/dev/null || true
    if [ "$rc" != 0 ]; then
        log "FAILED (rc=$rc): logs in $WORKDIR/logs"
        diagnostics
    fi
    exit "$rc"
}

# --- Cluster ---------------------------------------------------------------
vm_tools
vm_net_bridge
trap cleanup EXIT
mem_watch &
MEM_PID=$!
vm_boot 1 5120 8
vm_boot 2 "${WORKER_MEM:-5120}" 8
[ "$NODES" = 3 ] && vm_boot 3 "${WORKER_MEM:-5120}" 1
# shellcheck disable=SC2086
vm_ssh_up $VMS
# shellcheck disable=SC2086
vm_join $VMS
vm_kubeconfig "$WORKDIR/kubeconfig"
k get crd volumesnapshots.snapshot.storage.k8s.io >/dev/null || die "no VolumeSnapshot CRD on the cluster"

if [ -n "${AWAIT_IMAGE:-}" ]; then
    log "waiting for the image job"
    "$here/await-image.sh" "$(dirname "$image")" r-drbd-image
fi

log "loading the PR image on every node"
for n in $VMS; do
    vm_put "$n" "$image" /root/r-drbd.tar
    vm "$n" skopeo copy -q oci-archive:/root/r-drbd.tar containers-storage:localhost/r-drbd:ci
done

log "deploying the PR's deploy/base"
k apply --server-side -k "$here/deploy" >/dev/null
k -n "$SYS" rollout status ds/r-drbd-agent --timeout=300s
k -n "$SYS" rollout status deploy/r-drbd-controller --timeout=300s

log "Pools: node1 from a blank disk, node2 on a VG made by hand"
vm 2 vgcreate -q ci-vg /dev/disk/by-id/virtio-data2
vm 2 lvcreate -q -y --type thin-pool -l 90%FREE -n thin ci-vg
k apply -f - <<EOF
apiVersion: r-drbd.io/v1alpha1
kind: Pool
metadata: {name: node1-devices}
spec:
  node: node1
  tier: nvme
  vg: ci-devices
  thinPool: thin
  devices: [/dev/disk/by-id/virtio-data1]
  reclaimPolicy: Delete
---
apiVersion: r-drbd.io/v1alpha1
kind: Pool
metadata: {name: node2-vg}
spec: {node: node2, tier: nvme, vg: ci-vg, thinPool: thin}
EOF
k wait pools.r-drbd.io --all --for=condition=Available --timeout=300s

k create namespace "$NS" >/dev/null
k label --overwrite namespace "$NS" pod-security.kubernetes.io/enforce=privileged >/dev/null
# Already on every node: the checks pull nothing.
UTIL=$(k -n openshift-ovn-kubernetes get ds ovnkube-node -o jsonpath='{.spec.template.spec.containers[0].image}')

# --- Helpers -----------------------------------------------------------------
pvc() { # pvc NAME CLASS SIZE [SNAPSHOT]
    local src=""
    [ -z "${4:-}" ] || src="dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: $4}"
    kn apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec:
  storageClassName: $2
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: $3}}
  $src
EOF
}

pod() { # pod NAME NODE CLAIM [SCRIPT]: the claim at /data; waits for Ready
    kn apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  nodeSelector: {kubernetes.io/hostname: $2}
  restartPolicy: Never
  terminationGracePeriodSeconds: 1
  containers:
  - name: c
    image: $UTIL
    command: [sh, -c, '${4:-sleep infinity}']
    volumeMounts: [{name: d, mountPath: /data}]
  volumes: [{name: d, persistentVolumeClaim: {claimName: $3}}]
EOF
    kn wait "pod/$1" --for=condition=Ready --timeout=300s >/dev/null
}

px() { kn exec "$1" -- sh -c "$2"; }
gone() { kn delete --wait --timeout=300s "$@" >/dev/null; }

snap() { # snap NAME CLAIM: waits for readyToUse
    kn apply -f - <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: $1}
spec: {volumeSnapshotClassName: r-drbd, source: {persistentVolumeClaimName: $2}}
EOF
    kn wait "volumesnapshot/$1" --for=jsonpath='{.status.readyToUse}'=true --timeout=300s >/dev/null
}

volume() { kn get pvc "$1" -o jsonpath='{.spec.volumeName}'; }
phase() { k get volumes.r-drbd.io "$1" -o jsonpath='{.status.phase}'; }
phase_is() { [ "$(phase "$1")" = "$2" ]; }
write_pattern() { px "$1" 'dd if=/dev/urandom of=/data/pattern bs=1M count=64 conv=fsync status=none && sha256sum /data/pattern'; }
read_pattern() { px "$1" 'sha256sum /data/pattern'; }
size_gib() { px "$1" 'df -B1G --output=size /data | tail -1 | tr -d " "'; }
# kubelet grows a mounted file system on the pod's next sync, up to 90 s
# away; a changed annotation is one.
grew() {
    kn annotate --overwrite pod "$1" "r-drbd-ci/sync=$(date +%s)" && [ "$(size_gib "$1")" -ge "$2" ]
}

# --- Local volumes -----------------------------------------------------------
local_volume() { # local_volume N: provision, mount, write, snapshot, restore, expand, delete
    local n=$1 sum
    pvc "local$n" r-drbd-local 1Gi
    pod "local$n" "node$n" "local$n"
    sum=$(write_pattern "local$n")
    snap "local$n-snap" "local$n"
    pvc "local$n-restore" r-drbd-local 1Gi "local$n-snap"
    pod "local$n-restore" "node$n" "local$n-restore"
    [ "$(read_pattern "local$n-restore")" = "$sum" ] || die "local$n: the restore differs"
    kn patch pvc "local$n" -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' >/dev/null
    retry 180 "local$n grew to 2 GiB" grew "local$n" 2
    [ "$(read_pattern "local$n")" = "$sum" ] || die "local$n: data changed by the expand"
    gone pod "local$n" "local$n-restore"
    gone pvc "local$n-restore"
    gone volumesnapshot "local$n-snap"
    gone pvc "local$n"
    log "ok: local volume on node$n"
}
log "local volume on node1 and node2, beside the replicated checks"
local_volume 1 &
l1=$!
local_volume 2 &
l2=$!

# --- Replicated volume -------------------------------------------------------
log "replicas 2: write on node1, read on node2"
pvc rep r-drbd-replicated 1Gi
pod rep-a node1 rep
REP=$(volume rep)
retry 300 "$REP Ready" phase_is "$REP" Ready
sum=$(write_pattern rep-a)
gone pod rep-a
pod rep-b node2 rep
[ "$(read_pattern rep-b)" = "$sum" ] || die "rep: node2 reads other data than node1 wrote"
gone pod rep-b

if [ "$NODES" = 3 ]; then
    log "tiebreaker: diskless on node3"
    role=$(k get volumes.r-drbd.io "$REP" -o jsonpath='{.spec.assignment.replicas[?(@.node=="node3")].role}')
    [ "$role" = tiebreaker ] || die "$REP: node3 is '$role', not the tiebreaker"
fi

log "snapshot of replicas 2, restored to twice its size with no resync"
pod rep-a node1 rep
snap rep-snap rep
handle=$(k get volumesnapshotcontent "$(kn get volumesnapshot rep-snap -o jsonpath='{.status.boundVolumeSnapshotContentName}')" \
    -o jsonpath='{.status.snapshotHandle}')
identical() { [ "$(k get snapshots.r-drbd.io "$handle" -o jsonpath='{.status.copiesIdentical}')" = true ]; }
retry 300 "$handle copiesIdentical" identical
pvc rep-restore r-drbd-replicated 2Gi rep-snap
pod rep-restore node1 rep-restore
RESTORE=$(volume rep-restore)
retry 300 "$RESTORE Ready" phase_is "$RESTORE" Ready
retry 180 "rep-restore has 2 GiB" grew rep-restore 2
[ "$(read_pattern rep-restore)" = "$sum" ] || die "rep-restore: data differs from the source"
# DRBD logs every replication state change to the kernel log.
for n in 1 2; do
    klog=$(vm "$n" journalctl -k -b --no-pager | grep -F "$RESTORE" || true)
    [ -n "$klog" ] || die "node$n: no kernel log line for $RESTORE"
    if grep -E 'SyncSource|SyncTarget' <<< "$klog"; then die "$RESTORE resynced on node$n"; fi
done
gone pod rep-restore
# The source's DRBD metadata differed between the nodes and lies inside the
# larger disk: the backing LVs must still hold the same bytes.
minor=$(k get volumes.r-drbd.io "$RESTORE" -o jsonpath='{.spec.assignment.minor}')
bytes=$(vm 1 blockdev --getsize64 "/dev/drbd$minor")
[ "$bytes" -ge $((2 << 30)) ] || die "$RESTORE: $bytes bytes on node1"
backing_sum() { vm "$1" sh -c "dd if=/dev/$2/$RESTORE bs=4M iflag=direct,count_bytes count=$bytes status=none | sha256sum"; }
sum1=$(backing_sum 1 ci-devices)
sum2=$(backing_sum 2 ci-vg)
[ "$sum1" = "$sum2" ] || die "$RESTORE: the replicas differ: $sum1 $sum2"
gone pvc rep-restore
gone volumesnapshot rep-snap

log "expand while attached: XFS grows"
kn patch pvc rep -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' >/dev/null
retry 300 "rep grew to 2 GiB" grew rep-a 2
retry 300 "$REP Ready after the expand" phase_is "$REP" Ready
[ "$(read_pattern rep-a)" = "$sum" ] || die "rep: data changed by the expand"
gone pod rep-a

# Each file is written and fsynced, then summed; the writer stops at the
# stop file and exits non-zero on the first IO error.
# One line: it lands in a YAML flow scalar.
WRITER='set -e; rm -f /data/stop; i=0; : > /data/sums; while [ ! -e /data/stop ]; do dd if=/dev/urandom of=/data/f$i bs=256k count=1 conv=fsync status=none; sha256sum /data/f$i >> /data/sums; i=$((i+1)); sleep 0.5; done; sync; echo wrote $i'
written() { px rep-io 'wc -l < /data/sums'; }
stop_writer() {
    px rep-io 'touch /data/stop'
    kn wait pod/rep-io --for=jsonpath='{.status.phase}'=Succeeded --timeout=120s >/dev/null ||
        die "the writer failed: $(kn logs rep-io | tail -5)"
}
verify_on() { # verify_on NODE: every file the writer summed reads back there
    pod rep-check "$1" rep
    px rep-check 'cd /data && sha256sum -c --quiet sums' || die "rep: data differs on $1"
    gone pod rep-check
}

agents() { k -n "$SYS" get pod -l app=r-drbd-agent -o jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}'; }
agents_replaced() { # every agent pod new and Ready
    local now
    now=$(agents)
    [ "$(grep -c ' True$' <<< "$now")" = "$NODES" ] && [ "$(wc -l <<< "$now")" = "$NODES" ] &&
        ! grep -qxF -f <(cut -d' ' -f1 <<< "$old_agents") <(cut -d' ' -f1 <<< "$now")
}

wait "$l1" || die "local volume on node1"
wait "$l2" || die "local volume on node2"

log "agent restart during IO"
pod rep-io node1 rep "$WRITER"
sleep 10
old_agents=$(agents)
k -n "$SYS" delete pod -l app=r-drbd-agent --wait=false >/dev/null
retry 300 "every agent restarted" agents_replaced
before=$(written)
sleep 10
[ "$(written)" -gt "$before" ] || die "no write went through after the agent restart"
stop_writer
gone pod rep-io
verify_on node2

log "hard reset of node2"
pod rep-io node1 rep "$WRITER"
sleep 5
vm_monitor 2 system_reset
retry 120 "$REP Degraded" phase_is "$REP" Degraded
if [ "$NODES" = 3 ]; then
    # With the tiebreaker, node1 keeps quorum: writes go on.
    before=$(written)
    sleep 10
    [ "$(written)" -gt "$before" ] || die "no write went through while node2 was down"
fi
retry 600 "node2 back" vm 2 true
vm_boot_id 2 > "$WORKDIR/boot2"
retry 600 "node2 Ready" _node_ready 2
retry 600 "$REP Ready after node2 returned" phase_is "$REP" Ready
stop_writer
gone pod rep-io
verify_on node2

# --- Split brain -------------------------------------------------------------
agent_on() { k -n "$SYS" get pod -l app=r-drbd-agent --field-selector "spec.nodeName=node$1" -o name; }
drbd() { # drbd N ARGS...: drbdsetup on node N
    local pod
    pod=$(agent_on "$1")
    shift
    k -n "$SYS" exec "$pod" -c agent -- drbdsetup "$@"
}
agent_said() { k -n "$SYS" logs "$(agent_on "$1")" -c agent | grep -F "$2" | grep -qF "$REP"; }
rep_get() { k get volumes.r-drbd.io "$REP" -o jsonpath="$1"; }
rep_patch() { k patch volumes.r-drbd.io "$REP" --type merge -p "$1" >/dev/null; }
rep_is() { [ "$(rep_get "$1")" = "$2" ]; }
link_is() { # link_is STATE: node1 and node2 both report the other so
    rep_is '{.status.replicas[?(@.node=="node1")].peers.node2}' "$1" &&
        rep_is '{.status.replicas[?(@.node=="node2")].peers.node1}' "$1"
}
# Only DRBD, only between node1 and node2: node3 still gives both quorum.
cut_link() {
    vm 1 nft add table inet r_drbd_ci
    vm 1 nft add chain inet r_drbd_ci in '{ type filter hook input priority -300; }'
    vm 1 nft add rule inet r_drbd_ci in ip saddr "$(vm_ip 2)" tcp dport 11000-11999 drop
    vm 1 nft add rule inet r_drbd_ci in ip saddr "$(vm_ip 2)" tcp sport 11000-11999 drop
}
mend_link() { vm 1 nft delete table inet r_drbd_ci; }
# Read below DRBD: a Secondary does not open.
mark_of() { # mark_of N VG
    vm "$1" dd "if=/dev/$2/$REP" bs=1M skip=1900 count=1 iflag=direct status=none | sha256sum
}

if [ "$NODES" = 3 ]; then
    log "split brain: a withdrawn choice discards nothing, the final one does"
    retry 120 "$REP detached" rep_is '{.spec.attachments[*]}' ''
    dev=/dev/drbd$(rep_get '{.spec.assignment.minor}')
    cut_link
    retry 120 "node1 and node2 cut" link_is Connecting
    for n in 1 2; do
        drbd "$n" primary --force "$REP"
        vm "$n" dd if=/dev/urandom "of=$dev" bs=1M seek=1900 count=1 oflag=direct status=none
        drbd "$n" secondary "$REP"
    done
    mark1=$(mark_of 1 ci-devices)
    mark2=$(mark_of 2 ci-vg)
    [ "$mark1" != "$mark2" ] || die "both sides hold the same mark"
    mend_link
    retry 180 "split latched" rep_is '{.status.splitPairs[*].b}' node2
    retry 60 "both sides StandAlone" link_is StandAlone

    # node2 is told to discard, cannot reach node1, then is told not to.
    cut_link
    rep_patch '{"spec":{"resolve":{"survivor":"node1"}}}'
    retry 120 "node2 set to discard" agent_said 2 "discarding local data"
    retry 60 "both sides Connecting" link_is Connecting
    rep_patch '{"spec":{"resolve":null}}'
    retry 120 "node2 dropped the flag" agent_said 2 "new connection without a discard flag"
    mend_link
    retry 180 "split again" link_is StandAlone
    [ "$(mark_of 2 ci-vg)" = "$mark2" ] || die "node2 discarded its data for a withdrawn choice"

    rep_patch '{"spec":{"resolve":{"survivor":"node2"}}}'
    retry 300 "resolve cleared" rep_is '{.spec.resolve}' ''
    retry 300 "$REP Ready after the split" phase_is "$REP" Ready
    [ "$(mark_of 1 ci-devices)" = "$mark2" ] || die "node1 does not hold the survivor's data"
    [ "$(mark_of 2 ci-vg)" = "$mark2" ] || die "the survivor lost its data"
fi

# --- Teardown ----------------------------------------------------------------
log "delete everything: no LV, DRBD resource or resource file left"
gone pvc rep
no_volumes() {
    local v p
    v=$(k get volumes.r-drbd.io -o name) && p=$(k get pv -o name) && [ -z "$v$p" ]
}
retry 300 "every Volume and PV gone" no_volumes
for n in 1 2; do
    vg=ci-vg
    [ "$n" = 1 ] && vg=ci-devices
    # Read first: in a pipe with grep, a failed lvs would read as no LV.
    lvs=$(vm "$n" lvs --noheadings -o lv_name "$vg") || die "node$n: lvs failed"
    lvs=$(tr -d ' ' <<< "$lvs" | grep -vx thin || true)
    [ -z "$lvs" ] || die "node$n: LVs left: $lvs"
done
for n in $VMS; do
    res=$(drbd "$n" status)
    # With none, drbdsetup prints a comment line.
    res=$(grep -v '^#' <<< "$res" || true)
    [ -z "$res" ] || die "node$n: DRBD resources left: $res"
    files=$(vm "$n" find /var/lib/r-drbd -name '*.res')
    [ -z "$files" ] || die "node$n: resource files left: $files"
done

log "Pools deleted: the built VG goes, the hand-made one stays"
k delete pools.r-drbd.io --all --wait --timeout=300s >/dev/null
devices_vg_gone() {
    local vgs
    vgs=$(vm 1 vgs --noheadings -o vg_name) && ! grep -qw ci-devices <<< "$vgs"
}
retry 300 "node1 VG ci-devices removed" devices_vg_gone
vm 2 lvs ci-vg/thin >/dev/null || die "node2: the hand-made thin pool is gone"

log "no call was refused by RBAC"
for p in $(k -n "$SYS" get pod -o name); do
    denied=$(k -n "$SYS" logs "$p" --all-containers | grep -iF 'forbidden' | head -5 || true)
    [ -z "$denied" ] || die "$p: $denied"
done

vm_same_boot 1
vm_same_boot 2
[ "$NODES" = 3 ] && vm_same_boot 3
mem_peaks | tee "$WORKDIR/logs/memory-peaks.log"
log "two-node lane passed"
