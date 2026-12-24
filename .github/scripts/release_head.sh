#!/usr/bin/env bash
# Fails when release-plz would publish a commit other than HEAD, which is the one CI passed.
# For a release pull request merged with a merge commit it checks out the pull request's last
# commit instead. This repeats its choice:
# https://github.com/release-plz/release-plz/blob/937c8c1eb5708fc7239889f6e4a5445275769769/crates/release_plz_core/src/command/release.rs#L764
#
# Usage: GH_TOKEN=... release_head.sh    (in a full clone)
set -euo pipefail

repo=${GITHUB_REPOSITORY:-thcidale0808/pipedb}
head=$(git rev-parse HEAD)
if [[ $(git rev-parse --is-shallow-repository) != false ]]; then
  echo "::error::This needs the full history."
  exit 1
fi

pr=$(gh api "repos/$repo/commits/$head/pulls" \
  --jq '[.[] | select(.head.ref | startswith("release-plz-"))][0].number // empty')
[[ -n $pr ]] || exit 0

# The first page only, as release-plz reads it.
last=$(gh api "repos/$repo/pulls/$pr/commits" --jq '.[-1].sha // empty')
[[ -n $last && $last != "$head" ]] || exit 0

# A full clone has every ancestor, so a commit that is not here is not one.
git cat-file -e "$last^{commit}" 2> /dev/null || exit 0
status=0
git merge-base --is-ancestor "$last" "$head" || status=$?
[[ $status == 1 ]] && exit 0
echo "::error::release-plz would publish $last, not $head. Release pull request #$pr must be squash merged. See docs/releasing.md."
exit 1
