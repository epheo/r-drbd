#!/usr/bin/env bash
# What an operator meets sooner or later, on three VMs. Each wait is bounded.
# PART upgrade: an upgrade with volumes in use, then a power cut of every
# node at once. PART lost-node: a node lost for good, that comes back with
# its old disk.
# UPGRADE_FROM: a published image tag; by default the build deploy/base pins.
# AWAIT_IMAGE=1: the archive comes from this run's image job, once needed.
# Usage: faults.sh PART DISK_DIR IMAGE_ARCHIVE
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
part=$1
DISK=$(realpath "$2")
image=$(realpath -m "$3")
WORKDIR=$(realpath -m "${WORKDIR:-$(mktemp -d)}")
NODES=3
VOLATILE=1
mkdir -p "$WORKDIR"
# shellcheck source=cluster.sh
. "$here/cluster.sh"

REPO=ghcr.io/epheo/r-drbd
published() { git -C "$here" rev-parse -q --verify "${1#sha-}^{commit}" >/dev/null && skopeo inspect "docker://$REPO:$1" >/dev/null 2>&1; }
pinned_build() { # the last pin with an image: a release names its own before it exists
    local c tag
    for c in $(git -C "$here" log --format=%H -- ../../deploy/base/kustomization.yaml); do
        tag=$(git -C "$here" show "$c:deploy/base/kustomization.yaml" | sed -n 's/^ *newTag: *//p')
        if [ -n "$tag" ] && published "$tag"; then echo "$tag"; return; fi
    done
    die "no published build to upgrade from"
}
case $part in
    upgrade)
        old=${UPGRADE_FROM:-$(pinned_build)}
        published "$old" || die "$old is not a published build of this history"
        ;;
    lost-node) ;;
    *) die "no part $part" ;;
esac

# DRBD itself, not the Volume: after a power cut its status is of before.
in_sync() { # in_sync VOLUME N...: the disk there and its diskful peer's are UpToDate
    local v=$1 n st
    shift
    for n in "$@"; do
        st=$(drbd "$n" status "$v") && grep -q '^ *disk:UpToDate' <<< "$st" &&
            grep -q 'peer-disk:UpToDate' <<< "$st" || return 1
    done
}
node_up() { # this boot of node N is Ready
    [ "$(k get node "node$1" -o jsonpath='{.status.nodeInfo.bootID}')" = "$(cat "$WORKDIR/boot$1")" ] && _node_ready "$1"
}
agents_ready() { [ "$(agents | grep -c ' True$')" = "$NODES" ]; }

# --- Upgrade -----------------------------------------------------------------
upgrade() {
    log "deploying $old with its own manifests"
    mkdir -p "$WORKDIR/old/ci"
    git -C "$here/../.." archive "${old#sha-}" deploy | tar -x -C "$WORKDIR/old"
    sed -i 's/minReadySeconds: .*/minReadySeconds: 0/; s/--capacity-poll-interval=60s/--capacity-poll-interval=5s/' \
        "$WORKDIR"/old/deploy/base/*.yaml
    cat > "$WORKDIR/old/ci/kustomization.yaml" <<EOF
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources: [../deploy/base]
images: [{name: $REPO, newTag: $old}]
EOF
    deploy "$WORKDIR/old/ci"
    pools_12

    log "volumes in use and a snapshot on $old"
    pvc rep r-drbd-replicated 1Gi
    pvc local r-drbd-local 1Gi
    pod rep-io node1 rep "$WRITER"
    pod local node2 local
    REP=$(volume rep)
    retry 300 "$REP Ready" phase_is "$REP" Ready
    retry 120 "$REP in sync" in_sync "$REP" 1 2
    local_sum=$(write_pattern local)
    sleep 5
    old_files=$(acked)
    snap old-snap rep

    image_load
    since=$(vm 1 date +%s)
    log "upgrading under IO"
    deploy "$here/deploy"
    writes_go_on "after the upgrade"
    retry 120 "$REP in sync" in_sync "$REP" 1 2
    no_sync_since "$REP" "$since"
    [ "$(read_pattern local)" = "$local_sum" ] || die "local: data changed by the upgrade"

    log "the new build expands, restores and deletes what the old one made"
    kn patch pvc rep -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' >/dev/null
    retry 300 "rep grew to 2 GiB" grew rep-io 2
    pvc old-restore r-drbd-replicated 2Gi old-snap
    verify_on node2 old-restore "$old_files"
    gone pvc old-restore
    gone volumesnapshot old-snap
}

# --- Power cut ---------------------------------------------------------------
power_cut() {
    log "power cut of every node, under IO and while a snapshot copy is cleaned"
    no_copies() { # none of the snapshot or the restore above left
        local tags
        tags=$(vm 2 lvs --noheadings -o lv_tags ci-vg) && ! grep -q r-drbd.clean <<< "$tags"
    }
    retry 120 "old copies gone from node2" no_copies
    files=$(acked)
    kn apply -f - <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: cut-snap}
spec: {volumeSnapshotClassName: r-drbd, source: {persistentVolumeClaimName: rep}}
EOF
    # Any moment must do; this one leaves the most half done.
    vm 2 timeout 120 sh -c 'until lvs --noheadings -o lv_tags ci-vg | grep -q r-drbd.clean; do :; done' ||
        die "no snapshot copy was cleaned on node2"
    cut_files=$(acked)
    # shellcheck disable=SC2086
    vm_power_cut $VMS
    vm_start 1 5120
    vm_start 2 "${WORKER_MEM:-5120}"
    vm_start 3 "${WORKER_MEM:-5120}"
    # shellcheck disable=SC2086
    vm_ssh_up $VMS
    for n in $VMS; do retry 600 "node$n Ready again" node_up "$n"; done
    retry 300 "every agent Ready" agents_ready
    vm 2 lvs -o lv_name,lv_tags ci-vg

    gone pod rep-io local
    retry 300 "$REP in sync" in_sync "$REP" 1 2
    verify_on node1 rep "$cut_files"
    verify_on node2 rep "$cut_files"
    replicas_equal "$REP" 1 ci-devices 2 ci-vg
    pod local node2 local
    [ "$(read_pattern local)" = "$local_sum" ] || die "local: data lost in the power cut"
    gone pod local
    gone pvc local

    handle=$(handle_of cut-snap)
    retry 300 "$handle copiesIdentical" identical "$handle"
    pvc cut-restore r-drbd-replicated 3Gi cut-snap
    verify_on node2 cut-restore "$files"
    RESTORE=$(volume cut-restore)
    retry 300 "$RESTORE in sync" in_sync "$RESTORE" 1 2
    no_sync_since "$RESTORE" 0
    replicas_equal "$RESTORE" 1 ci-devices 2 ci-vg
    gone pvc cut-restore
    gone volumesnapshot cut-snap
}

# --- Node lost for good ------------------------------------------------------
diskful_on() { # diskful_on N N: exactly these two
    local on
    on=$(rep_get '{range .spec.assignment.replicas[?(@.role=="diskful")]}{.node}{"\n"}{end}' | sort | xargs)
    [ "$on" = "node$1 node$2" ]
}
node_not_ready() { [ "$(k get node "node$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" != True ]; }
minor_of() { k get volumes.r-drbd.io "$1" -o jsonpath='{.spec.assignment.minor}'; }
lost_node() {
    image_load
    log "deploying the PR's deploy/base"
    deploy "$here/deploy"
    pools_12
    pvc rep r-drbd-replicated 2Gi
    pvc doomed r-drbd-replicated 1Gi
    pod rep-io node2 rep "$WRITER"
    REP=$(volume rep)
    retry 300 "$REP Ready" phase_is "$REP" Ready
    retry 120 "$REP in sync" in_sync "$REP" 1 2
    pod doomed node1 doomed
    DOOMED=$(volume doomed)
    retry 300 "$DOOMED in sync" in_sync "$DOOMED" 1 2
    gone pod doomed
    minor=$(minor_of "$DOOMED")
    # From here on, not before: node2 had to be the only choice beside node1.
    pool_from_disk 3
    pools_available

    log "node2 lost under IO: its pod moves to node1, its replica to node3"
    files=$(acked)
    vm_power_cut 2
    retry 180 "node2 NotReady" node_not_ready 2
    k taint node node2 node.kubernetes.io/out-of-service=nodeshutdown:NoExecute >/dev/null
    kn wait pod/rep-io --for=delete --timeout=300s >/dev/null
    verify_on node1 rep "$files"
    pod rep-io node1 rep "$WRITER"
    k delete node node2 >/dev/null
    rep_patch '{"spec":{"evict":["node2"]}}'
    retry 300 "$REP moved to node3" diskful_on 1 3
    retry 300 "evict cleared" rep_is '{.spec.evict[*]}' ''
    retry 300 "$REP in sync" in_sync "$REP" 1 3
    writes_go_on "after the rebuild"
    kn patch pvc rep -p '{"spec":{"resources":{"requests":{"storage":"3Gi"}}}}' >/dev/null
    retry 300 "rep grew to 3 GiB" grew rep-io 3
    # All of it written while node2 was gone.
    files=$(acked)
    stop_writer
    gone pod rep-io
    verify_on node3 rep "$files"
    replicas_equal "$REP" 1 ci-devices 3 ci-devices

    log "a volume deleted while node2 is away leaves its number to another"
    gone pvc doomed
    k wait "volumes.r-drbd.io/$DOOMED" --for=delete --timeout=300s >/dev/null
    pvc next r-drbd-replicated 1Gi
    pod next node1 next
    NEXT=$(volume next)
    [ "$(minor_of "$NEXT")" = "$minor" ] || die "$NEXT did not get the minor of $DOOMED"

    log "node2 comes back with its old disk"
    vm_start 2 "${WORKER_MEM:-5120}"
    vm_ssh_up 2
    retry 600 "node2 Ready again" node_up 2
    retry 300 "every agent Ready" agents_ready
    diskful_on 1 3 || die "$REP: node2 took its replica back"
    verify_on node2 rep "$files"

    retry 300 "$NEXT has its tiebreaker on node2" drbd 2 status "$NEXT"
    gone pod next
    gone pvc next

    log "the replica moves back over the old copy, by now too small"
    rep_patch '{"spec":{"evict":["node3"]}}'
    retry 300 "$REP moved to node2" diskful_on 1 2
    retry 300 "$REP in sync" in_sync "$REP" 1 2
    verify_on node2 rep "$files"
    replicas_equal "$REP" 1 ci-devices 2 ci-vg

    log "the delete takes the old copy on node3 along"
    old_copy_on_3() { [ "$(rep_get '{.status.oldCopies[*].node}')" = node3 ]; }
    retry 60 "$REP names its old copy on node3" old_copy_on_3
    vm 3 lvs "ci-devices/$REP" >/dev/null || die "$REP: no old copy on node3"
    gone pvc rep
    k wait "volumes.r-drbd.io/$REP" --for=delete --timeout=300s >/dev/null
    local n lvs
    for n in 1:ci-devices 2:ci-vg 3:ci-devices; do
        # Read first: in a pipe with grep, a failed lvs would read as no LV.
        lvs=$(vm "${n%:*}" lvs --noheadings -o lv_name "${n#*:}") || die "node${n%:*}: lvs failed"
        ! grep -qw -- "$REP" <<< "$lvs" || die "node${n%:*}: $REP left behind"
    done
}

cluster_up 8 8 8
case $part in
    upgrade)
        upgrade
        power_cut
        gone pvc rep
        ;;
    lost-node) lost_node ;;
esac
for n in $VMS; do vm_same_boot "$n"; done
mem_peaks | tee "$WORKDIR/logs/memory-peaks.log"
log "faults lane passed: $part"
