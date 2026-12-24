#!/usr/bin/env bash
# Tests require_ci.sh with a stand-in for gh.
set -euo pipefail

check="$(dirname "$0")/require_ci.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
broken=0

# Answers the two requests with what --jq would print. FAIL_ON names a request that errors.
cat > "$work/gh" <<'STUB'
#!/usr/bin/env bash
case "$*" in
  *workflows/ci.yml/runs*) request=runs answer=$STUB_RUN ;;
  *) request=jobs answer=$STUB_JOBS ;;
esac
if [[ $request == "${FAIL_ON:-}" ]]; then
  echo "gh: HTTP 502" >&2
  exit 1
fi
printf '%b' "$answer"
STUB
chmod +x "$work/gh"

sha=0123456789012345678901234567890123456789
other=9876543210987654321098765432109876543210
run="7 completed $sha"
green='success\tCI passed\nsuccess\tmacOS (arm64)\n'

expect() {
  local want=$1 title=$2 commit=$3 got=pass
  PATH="$work:$PATH" WAIT_MINUTES=0 STUB_RUN=$4 STUB_JOBS=$5 FAIL_ON=${6:-} \
    "$check" "$commit" > "$work/log" 2>&1 || got=fail
  if [[ $got == "$want" ]]; then
    echo "ok    $title: $got"
  else
    echo "WRONG $title: $got, wanted $want"
    cat "$work/log"
    broken=1
  fi
}

expect pass "CI and arm64 green" "$sha" "$run" "$green"
expect fail "arm64 cancelled, Intel green" "$sha" "$run" \
  'success\tCI passed\ncancelled\tmacOS (arm64)\nsuccess\tmacOS (Intel fallback)\n'
expect fail "CI failed" "$sha" "$run" 'failure\tCI passed\nsuccess\tmacOS (arm64)\n'
expect fail "no run before the deadline" "$sha" "" "$green"
expect fail "run still going at the deadline" "$sha" "7 in_progress $sha" "$green"
expect fail "API error listing runs" "$sha" "$run" "$green" runs
expect fail "API error listing jobs" "$sha" "$run" "$green" jobs
expect fail "empty SHA" "" "$run" "$green"
expect fail "short SHA" "0123456" "$run" "$green"
expect fail "a branch name" "main" "$run" "$green"
expect fail "run of another commit" "$sha" "7 completed $other" "$green"

exit "$broken"
