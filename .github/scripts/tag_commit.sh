#!/usr/bin/env bash
# Prints the commit of a release tag, and fails unless the workflow run is on that commit.
# The build provenance names the run's commit, whatever was checked out.
#
# Usage: GH_TOKEN=... GITHUB_SHA=... tag_commit.sh <tag>
set -euo pipefail

tag=$1
repo=${GITHUB_REPOSITORY:-thcidale0808/pipedb}

# On its own line, so that a failed lookup stops the script.
sha=$(gh api "repos/$repo/commits/refs/tags/$tag" --jq .sha)
if [[ $sha != "${GITHUB_SHA:?}" ]]; then
  echo "::error::$tag is at $sha and this run is on $GITHUB_SHA. Run it again with --ref $tag." >&2
  exit 1
fi
echo "$sha"
