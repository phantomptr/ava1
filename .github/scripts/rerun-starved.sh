#!/usr/bin/env bash
# Run a finished ci run's failed jobs again when all that went wrong is that they never got a machine
# (GitHub's macOS machines run short at times).
#
#   rerun-starved.sh RUN_ID [--dry-run]
#
# A real failure beside them, a run cancelled by a newer push, and a third attempt are left alone.
set -euo pipefail

run=$1
dry=${2:-}
repo=$GITHUB_REPOSITORY

read -r attempt branch event < <(gh api "repos/$repo/actions/runs/$run" --jq '"\(.run_attempt) \(.head_branch) \(.event)"')
[ "$attempt" -lt 3 ] || { echo "run $run is on attempt $attempt: left for a person"; exit 0; }

# "ci gate" only repeats what the others say.
jobs=$(gh api "repos/$repo/actions/runs/$run/jobs?per_page=100" --jq \
  '.jobs[] | select(.name != "ci gate" and .conclusion != "success" and .conclusion != "skipped") | "\(.id) \(.name)"')
[ -n "$jobs" ] || { echo "no failed job in run $run"; exit 0; }
while read -r id name; do
  notes=$(gh api "repos/$repo/check-runs/$id/annotations" --jq '.[].message')
  case $notes in
    *"not acquired by Runner"*) echo "never got a machine: $name" ;;
    *) echo "failed or cancelled for another reason: $name"; exit 0 ;;
  esac
done <<< "$jobs"

# One run per branch and event: starting an old one again would cancel the newer.
newest=$(gh api -X GET "repos/$repo/actions/workflows/ci.yml/runs" -f branch="$branch" -f event="$event" -F per_page=1 \
  --jq '.workflow_runs[0].id')
[ "$newest" = "$run" ] || { echo "run $newest is newer on this branch"; exit 0; }
echo "starting the failed jobs of run $run again"
[ "$dry" = --dry-run ] || gh run rerun "$run" --repo "$repo" --failed
