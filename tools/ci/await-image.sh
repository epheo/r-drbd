#!/usr/bin/env bash
# Artifacts of this run's image job, for a lane that boots its VMs while
# the image still builds. Waits for the job, not for the artifact: a rerun
# would find the one of the attempt before, and publish ships the last.
# Usage: await-image.sh DIR ARTIFACT...
# Needs GH_TOKEN with actions: read, and the runner's GITHUB_* variables.
set -euo pipefail

dir=$1
shift
: "${GH_TOKEN:?}" "${GITHUB_REPOSITORY:?}" "${GITHUB_RUN_ID:?}"
deadline=$(($(date +%s) + 1500))
while :; do
    # One failed API call is no answer.
    result=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/jobs?filter=latest&per_page=100" \
        --jq '.jobs[] | select(.name == "image") | .conclusion // ""') || result=""
    case $result in
        success) break ;;
        "") ;;
        *) echo "FAIL: the image job ended with $result" >&2; exit 1 ;;
    esac
    [ "$(date +%s)" -lt "$deadline" ] || { echo "FAIL: no image after 25 min" >&2; exit 1; }
    sleep 10
done
mkdir -p "$dir"
for name in "$@"; do
    # The newest: a full rerun leaves one of each attempt under one name.
    id=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/artifacts?name=$name&per_page=100" \
        --jq '.artifacts | max_by(.id) | .id')
    gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$id/zip" > "$dir/$name.zip"
    unzip -qo "$dir/$name.zip" -d "$dir"
    rm "$dir/$name.zip"
done
