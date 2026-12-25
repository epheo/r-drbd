# shellcheck shell=bash
# A MicroShift cluster across VMs of the CI disk, and the checks the lanes
# on it share: node1 the control plane, the others workers, each with a
# data disk.
#
# Sourced, after the caller set here, DISK, WORKDIR, NODES and image. On
# failure the cluster state, the r-drbd logs and every node's journal land
# in $WORKDIR/logs.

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
cluster_up() { # cluster_up GIB...: each VM's data disk
    local n mem
    vm_tools
    vm_net_bridge
    trap cleanup EXIT
    mem_watch &
    MEM_PID=$!
    for n in $VMS; do
        mem=5120
        [ "$n" = 1 ] || mem=${WORKER_MEM:-5120}
        vm_boot "$n" "$mem" "${!n}"
    done
    # shellcheck disable=SC2086
    vm_ssh_up $VMS
    # shellcheck disable=SC2086
    vm_join $VMS
    vm_kubeconfig "$WORKDIR/kubeconfig"
    k get crd volumesnapshots.snapshot.storage.k8s.io >/dev/null || die "no VolumeSnapshot CRD on the cluster"
    k create namespace "$NS" >/dev/null
    k label --overwrite namespace "$NS" pod-security.kubernetes.io/enforce=privileged >/dev/null
    # Already on every node: the checks pull nothing.
    UTIL=$(k -n openshift-ovn-kubernetes get ds ovnkube-node -o jsonpath='{.spec.template.spec.containers[0].image}')
}

image_load() { # the PR's image, on every node
    local n
    if [ -n "${AWAIT_IMAGE:-}" ]; then
        log "waiting for the image job"
        "$here/await-image.sh" "$(dirname "$image")" r-drbd-image
    fi
    log "loading the PR image on every node"
    for n in $VMS; do
        vm_put "$n" "$image" /root/r-drbd.tar
        vm "$n" skopeo copy -q oci-archive:/root/r-drbd.tar containers-storage:localhost/r-drbd:ci
        # Nothing pulls it again if a power cut takes it.
        vm "$n" sync
    done
}

deploy() { # deploy KUSTOMIZATION
    k apply --server-side -k "$1" >/dev/null
    k -n "$SYS" rollout status ds/r-drbd-agent --timeout=300s
    k -n "$SYS" rollout status deploy/r-drbd-controller --timeout=300s
}

pool_from_disk() { # pool_from_disk N
    k apply -f - <<EOF
apiVersion: r-drbd.io/v1alpha1
kind: Pool
metadata: {name: node$1-devices}
spec:
  node: node$1
  tier: nvme
  vg: ci-devices
  thinPool: thin
  devices: [/dev/disk/by-id/virtio-data$1]
  reclaimPolicy: Delete
EOF
}
pools_available() { k wait pools.r-drbd.io --all --for=condition=Available --timeout=300s; }
pools_12() {
    log "Pools: node1 from a blank disk, node2 on a VG made by hand"
    vm 2 vgcreate -q ci-vg /dev/disk/by-id/virtio-data2
    vm 2 lvcreate -q -y --type thin-pool -l 90%FREE -n thin ci-vg
    pool_from_disk 1
    k apply -f - <<EOF
apiVersion: r-drbd.io/v1alpha1
kind: Pool
metadata: {name: node2-vg}
spec: {node: node2, tier: nvme, vg: ci-vg, thinPool: thin}
EOF
    pools_available
}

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
handle_of() { # handle_of SNAPSHOT: its Snapshot object
    k get volumesnapshotcontent "$(kn get volumesnapshot "$1" -o jsonpath='{.status.boundVolumeSnapshotContentName}')" \
        -o jsonpath='{.status.snapshotHandle}'
}
identical() { [ "$(k get snapshots.r-drbd.io "$1" -o jsonpath='{.status.copiesIdentical}')" = true ]; }

# DRBD logs every replication state change to the kernel log.
no_sync_since() { # no_sync_since VOLUME EPOCH: on node1 and node2, this boot
    local n klog
    for n in 1 2; do
        klog=$(vm "$n" journalctl -k -b --since "@$2" --no-pager)
        klog=$(grep -F "$1" <<< "$klog" || true)
        # From the start of the boot, no line at all means a blind check.
        [ "$2" != 0 ] || [ -n "$klog" ] || die "node$n: no kernel log line for $1"
        if grep -E 'SyncSource|SyncTarget' <<< "$klog"; then die "$1 resynced on node$n"; fi
    done
}

# Read below DRBD, over the whole device, with nothing attached.
replicas_equal() { # replicas_equal VOLUME N VG N VG
    local minor bytes sum1 sum2
    retry 120 "$1 detached" detached "$1"
    minor=$(k get volumes.r-drbd.io "$1" -o jsonpath='{.spec.assignment.minor}')
    bytes=$(vm "$2" blockdev --getsize64 "/dev/drbd$minor")
    [ "$bytes" -ge $((1 << 30)) ] || die "$1: $bytes bytes on node$2"
    sum1=$(_backing_sum "$2" "$3" "$1" "$bytes")
    sum2=$(_backing_sum "$4" "$5" "$1" "$bytes")
    [ "$sum1" = "$sum2" ] || die "$1: node$2 and node$4 differ: $sum1 $sum2"
    log "ok: $1 holds the same bytes on node$2 and node$4"
}
detached() {
    local at
    at=$(k get volumes.r-drbd.io "$1" -o jsonpath='{.spec.attachments[*]}') && [ -z "$at" ]
}
_backing_sum() { vm "$1" bash -c "set -o pipefail; dd if=/dev/$2/$3 bs=4M iflag=direct,count_bytes count=$4 status=none | sha256sum"; }

# Each file is written and fsynced, then summed; /tmp/acked counts the sums
# fsynced as well. The writer goes on after the files already summed, stops
# at the stop file and exits non-zero on the first IO error.
# One line: it lands in a YAML flow scalar.
WRITER='set -e; rm -f /data/stop; touch /data/sums; i=$(wc -l < /data/sums); while [ ! -e /data/stop ]; do dd if=/dev/urandom of=/data/f$i bs=256k count=1 conv=fsync status=none; sha256sum /data/f$i >> /data/sums; sync /data/sums; i=$((i+1)); echo $i > /tmp/acked; sleep 0.5; done; sync; echo wrote $i'
written() { px rep-io 'wc -l < /data/sums'; }
stop_writer() {
    px rep-io 'touch /data/stop'
    kn wait pod/rep-io --for=jsonpath='{.status.phase}'=Succeeded --timeout=120s >/dev/null ||
        die "the writer failed: $(kn logs rep-io | tail -5)"
}
acked() { px rep-io 'cat /tmp/acked'; }
writes_go_on() { # writes_go_on WHEN
    local before
    before=$(written)
    sleep 10
    [ "$(written)" -gt "$before" ] || die "no write went through $1"
}
verify_on() { # verify_on NODE CLAIM [COUNT]: every file summed, at least COUNT, reads back there
    local n
    pod rep-check "$1" "$2"
    n=$(px rep-check 'wc -l < /data/sums')
    [ "$n" -ge "${3:-1}" ] || die "$2: $n files on $1, ${3:-1} were acknowledged"
    px rep-check 'sha256sum -c --quiet /data/sums' || die "$2: data differs on $1"
    gone pod rep-check
}

agents() { k -n "$SYS" get pod -l app=r-drbd-agent -o jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}'; }
agents_replaced() { # every agent pod new and Ready
    local now
    now=$(agents)
    [ "$(grep -c ' True$' <<< "$now")" = "$NODES" ] && [ "$(wc -l <<< "$now")" = "$NODES" ] &&
        ! grep -qxF -f <(cut -d' ' -f1 <<< "$old_agents") <(cut -d' ' -f1 <<< "$now")
}

agent_on() { k -n "$SYS" get pod -l app=r-drbd-agent --field-selector "spec.nodeName=node$1" -o name; }
drbd() { # drbd N ARGS...: drbdsetup on node N
    local pod
    pod=$(agent_on "$1")
    shift
    k -n "$SYS" exec "$pod" -c agent -- drbdsetup "$@"
}

# $REP: the lane's replicated volume.
rep_get() { k get volumes.r-drbd.io "$REP" -o jsonpath="$1"; }
rep_patch() { k patch volumes.r-drbd.io "$REP" --type merge -p "$1" >/dev/null; }
rep_is() { [ "$(rep_get "$1")" = "$2" ]; }
