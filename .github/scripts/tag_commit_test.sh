#!/usr/bin/env bash
# Tests tag_commit.sh with a stand-in for gh.
set -euo pipefail

check="$(dirname "$0")/tag_commit.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
broken=0

cat > "$work/gh" <<'STUB'
#!/usr/bin/env bash
if [[ -z ${STUB_SHA:-} ]]; then
  echo "gh: HTTP 422" >&2
  exit 1
fi
echo "$STUB_SHA"
STUB
chmod +x "$work/gh"

sha=0123456789012345678901234567890123456789
other=9876543210987654321098765432109876543210

# The commit of the tag, then the commit the run is on. Only a pass may print a commit.
expect() {
  local want=$1 title=$2 got=pass out
  out=$(PATH="$work:$PATH" STUB_SHA=$3 GITHUB_SHA=$4 "$check" v0.1.0 2> "$work/log") || got=fail
  if [[ $got == "$want" && $out == "$([[ $want == pass ]] && echo "$sha")" ]]; then
    echo "ok    $title: $got"
  else
    echo "WRONG $title: $got and \"$out\", wanted $want"
    cat "$work/log"
    broken=1
  fi
}

expect pass "the run is on the tag's commit" "$sha" "$sha"
expect fail "the run is on another commit" "$sha" "$other"
grep -q -- '--ref v0.1.0' "$work/log" || { echo "WRONG the error does not say --ref"; broken=1; }
expect fail "the lookup failed" "" "$sha"

exit "$broken"
