#!/usr/bin/env bash
# Tests release_head.sh on real histories, with a stand-in for gh.
set -euo pipefail

check="$(cd "$(dirname "$0")" && pwd)/release_head.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
broken=0

cat > "$work/gh" <<'STUB'
#!/usr/bin/env bash
case "$*" in
  *"/commits/"*"/pulls"*) request=pulls answer=$STUB_PR ;;
  *) request=commits answer=$STUB_LAST ;;
esac
if [[ $request == "${FAIL_ON:-}" ]]; then
  echo "gh: HTTP 502" >&2
  exit 1
fi
echo "$answer"
STUB
chmod +x "$work/gh"

git() { command git -c user.name=test -c user.email=test@invalid -c commit.gpgsign=false "$@"; }
commit() { git commit -q --allow-empty -m "$1"; }

# main moves on while a release branch is open, then the branch lands in one of three ways.
for way in merge squash rebase; do
  git init -q -b main "$work/$way"
  cd "$work/$way"
  commit start
  git switch -q -c release-plz-x
  echo release > version
  git add version
  commit release
  git rev-parse HEAD > "$work/$way.last"
  git switch -q main
  commit other
  case $way in
    merge) git merge -q --no-ff -m merged release-plz-x ;;
    squash) git merge -q --squash release-plz-x > /dev/null && commit squashed ;;
    rebase) git cherry-pick release-plz-x > /dev/null ;;
  esac
done
git clone -q --depth 1 "file://$work/squash" "$work/shallow"

expect() {
  local want=$1 title=$2 dir=$3 got=pass
  (cd "$work/$dir" && PATH="$work:$PATH" STUB_PR=$4 STUB_LAST=$5 FAIL_ON=${6:-} "$check") \
    > "$work/log" 2>&1 || got=fail
  if [[ $got == "$want" ]]; then
    echo "ok    $title: $got"
  else
    echo "WRONG $title: $got, wanted $want"
    cat "$work/log"
    broken=1
  fi
}

expect fail "release PR, merge commit" merge 7 "$(cat "$work/merge.last")"
expect pass "release PR, squash" squash 7 "$(cat "$work/squash.last")"
expect pass "release PR, rebase" rebase 7 "$(cat "$work/rebase.last")"
expect pass "release PR, commit not fetched" squash 7 0123456789012345678901234567890123456789
expect pass "merge commit of another PR" merge "" ""
expect fail "API error finding the PR" merge 7 "$(cat "$work/merge.last")" pulls
expect fail "API error listing its commits" merge 7 "$(cat "$work/merge.last")" commits
expect fail "shallow clone" shallow 7 "$(cat "$work/squash.last")"

exit "$broken"
