#!/usr/bin/env bash
# Tests ci_gate.sh against made-up runs.
set -euo pipefail

gate="$(dirname "$0")/ci_gate.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
broken=0

# A run in which everything succeeded and the fallback was not needed.
for name in "Rust format, lint and docs" "Rust tests (ubuntu-latest)" "Rust minimum version" \
  "psql 18 against the server" "Streams against a Kafka broker" \
  "Streams against a RabbitMQ broker" "Streams against an SQS server" \
  "Storage against an S3 emulator" \
  "Dependency advisories, licences and sources" \
  "Workflow lint" "Linux passed" "macOS (arm64)"; do
  printf 'success\t%s\n' "$name"
done > "$work/green"
printf 'skipped\tmacOS (Intel fallback)\n' >> "$work/green"

# Gives a job of the green run another conclusion, or removes it when the conclusion is empty.
with() {
  awk -F '\t' -v OFS='\t' -v name="$1" -v result="$2" \
    '$2 == name { if (result == "") next; $1 = result } { print }' "$3"
}

expect() {
  local want=$1 title=$2 started=$3 file=$4 got=pass
  GITHUB_STEP_SUMMARY=/dev/null ARM64_STARTED=$started "$gate" "$file" > "$work/log" || got=fail
  if [[ $got == "$want" ]]; then
    echo "ok    $title: $got"
  else
    echo "WRONG $title: $got, wanted $want"
    cat "$work/log"
    broken=1
  fi
}

arm="macOS (arm64)"
intel="macOS (Intel fallback)"
rust="Rust tests (ubuntu-latest)"

expect pass "arm64 passed" true "$work/green"
for result in failure cancelled skipped ""; do
  with "$rust" "$result" "$work/green" > "$work/run"
  expect fail "a Linux job is ${result:-missing}" true "$work/run"
done
expect fail "an empty run" "" /dev/null
{ cat "$work/green"; printf 'failure\tA new job\n'; } > "$work/run"
expect fail "an unlisted job failed" true "$work/run"

for result in failure cancelled; do
  with "$arm" "$result" "$work/green" | with "$intel" success /dev/stdin > "$work/run"
  expect fail "arm64 started, then $result, Intel passed" true "$work/run"
done

with "$arm" cancelled "$work/green" > "$work/never"
with "$intel" success "$work/never" > "$work/run"
expect pass "arm64 never started, Intel passed" "" "$work/run"
grep -q 'arm64 is unproven' "$work/log" || { echo "WRONG no unproven warning"; broken=1; }
for result in failure cancelled skipped ""; do
  with "$intel" "$result" "$work/never" > "$work/run"
  expect fail "arm64 never started, Intel ${result:-missing}" "" "$work/run"
done

exit "$broken"
