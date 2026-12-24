#!/usr/bin/env bash
# Waits for CI on a commit of main, then succeeds only if it passed there, macOS on native
# arm64 included. Publishing depends on this. Anything else, a missing run included, fails.
#
# Usage: GH_TOKEN=... require_ci.sh <commit sha>
set -euo pipefail

sha=${1:-}
# An empty one would make GitHub answer with the latest run of any commit.
if [[ ! $sha =~ ^[0-9a-f]{40}$ ]]; then
  echo "::error::Not a commit SHA: \"$sha\"."
  exit 1
fi
repo=${GITHUB_REPOSITORY:-thcidale0808/pipedb}
deadline=$((SECONDS + ${WAIT_MINUTES:-330} * 60))

while :; do
  run=$(gh api "repos/$repo/actions/workflows/ci.yml/runs?head_sha=$sha&event=push&branch=main" \
    --jq '.workflow_runs[0] // empty | "\(.id) \(.status) \(.head_sha)"')
  read -r id status head <<< "$run" || true
  if [[ -n $run && ${head:-} != "$sha" ]]; then
    echo "::error::Asked for the CI run of $sha and got one of ${head:-no commit}."
    exit 1
  fi
  [[ ${status:-} == completed ]] && break
  if ((SECONDS >= deadline)); then
    echo "::error::No finished CI run on main for $sha."
    exit 1
  fi
  sleep "${POLL_SECONDS:-60}"
done

jobs=$(gh api --paginate "repos/$repo/actions/runs/$id/jobs?filter=latest" \
  --jq '.jobs[] | [.conclusion // "unfinished", .name] | @tsv')
for name in "CI passed" "macOS (arm64)"; do
  if ! grep -qxF "success"$'\t'"$name" <<< "$jobs"; then
    echo "::error::\"$name\" did not succeed on $sha (run $id). Re-run CI there, then run this again."
    exit 1
  fi
done
echo "CI passed on $sha, macOS on arm64 included (run $id)."
