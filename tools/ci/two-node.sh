#!/usr/bin/env bash
# r-drbd across VMs of the CI disk: node1 the control plane, node2 a
# worker, both with a spare disk; NODES=3 adds node3, a worker without one
# that only holds tiebreakers. The PR's image and deploy/base, one Pool
# built from a blank disk, one on a VG made by hand, then smoke checks of
# what one host cannot show. Each wait is bounded.
# AWAIT_IMAGE=1: the archive comes from this run's image job, after the boot.
# Usage: two-node.sh DISK_DIR IMAGE_ARCHIVE
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
DISK=$(realpath "$1")
image=$(realpath -m "$2")
WORKDIR=$(realpath -m "${WORKDIR:-$(mktemp -d)}")
NODES=${NODES:-2}
mkdir -p "$WORKDIR"
# shellcheck source=cluster.sh
. "$here/cluster.sh"

cluster_up 8 8 1
image_load
log "deploying the PR's deploy/base"
deploy "$here/deploy"
pools_12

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
handle=$(handle_of rep-snap)
retry 300 "$handle copiesIdentical" identical "$handle"
pvc rep-restore r-drbd-replicated 2Gi rep-snap
pod rep-restore node1 rep-restore
RESTORE=$(volume rep-restore)
retry 300 "$RESTORE Ready" phase_is "$RESTORE" Ready
retry 180 "rep-restore has 2 GiB" grew rep-restore 2
[ "$(read_pattern rep-restore)" = "$sum" ] || die "rep-restore: data differs from the source"
no_sync_since "$RESTORE" 0
gone pod rep-restore
# The source's DRBD metadata differed between the nodes and lies inside the
# larger disk.
replicas_equal "$RESTORE" 1 ci-devices 2 ci-vg
gone pvc rep-restore
gone volumesnapshot rep-snap

log "expand while attached: XFS grows"
kn patch pvc rep -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' >/dev/null
retry 300 "rep grew to 2 GiB" grew rep-a 2
retry 300 "$REP Ready after the expand" phase_is "$REP" Ready
[ "$(read_pattern rep-a)" = "$sum" ] || die "rep: data changed by the expand"
gone pod rep-a

wait "$l1" || die "local volume on node1"
wait "$l2" || die "local volume on node2"

log "agent restart during IO"
pod rep-io node1 rep "$WRITER"
sleep 10
old_agents=$(agents)
k -n "$SYS" delete pod -l app=r-drbd-agent --wait=false >/dev/null
retry 300 "every agent restarted" agents_replaced
writes_go_on "after the agent restart"
stop_writer
gone pod rep-io
verify_on node2 rep

log "hard reset of node2"
pod rep-io node1 rep "$WRITER"
sleep 5
vm_monitor 2 system_reset
retry 120 "$REP Degraded" phase_is "$REP" Degraded
if [ "$NODES" = 3 ]; then
    # With the tiebreaker, node1 keeps quorum: writes go on.
    writes_go_on "while node2 was down"
fi
retry 600 "node2 back" vm 2 true
vm_boot_id 2 > "$WORKDIR/boot2"
retry 600 "node2 Ready" _node_ready 2
retry 600 "$REP Ready after node2 returned" phase_is "$REP" Ready
stop_writer
gone pod rep-io
verify_on node2 rep

# --- Split brain -------------------------------------------------------------
agent_said() { k -n "$SYS" logs "$(agent_on "$1")" -c agent | grep -F "$2" | grep -qF "$REP"; }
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
