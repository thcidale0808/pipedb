#!/usr/bin/env bash
# Decides "CI passed". Reads the jobs of a CI run, one "conclusion<TAB>name" per line, and
# needs every Linux job and one full macOS pass. See docs/ci.md.
#
# Usage: ARM64_STARTED=true|'' ci_gate.sh jobs.tsv
set -euo pipefail

jobs=$1
arm64="macOS (arm64)"
intel="macOS (Intel fallback)"
failed=0

fail() {
  echo "::error::$1"
  failed=1
}

conclusion() {
  awk -F '\t' -v name="$1" '$2 == name { print $1 }' "$jobs"
}

# Named here so that a job which is missing from the run fails it too.
linux=(
  "Rust format, lint and docs"
  "Rust tests (ubuntu-latest)"
  "Rust minimum version"
  "Python format and lint"
  "Python and parity tests (ubuntu-latest, 3.11)"
  "Python and parity tests (ubuntu-latest, 3.12)"
  "Python and parity tests (ubuntu-latest, 3.13)"
  "Python and parity tests (ubuntu-latest, 3.14)"
  "Python and parity tests (ubuntu-latest, 3.15)"
  "psql 18 against both servers"
  "Dependency advisories, licences and sources"
  "Workflow lint"
  "Linux passed"
)
for name in "${linux[@]}"; do
  [[ $(conclusion "$name") == success ]] || fail "$name: $(conclusion "$name" | grep . || echo missing)"
done

# A job added to the workflow and not to the list above still has to succeed.
while IFS=$'\t' read -r result name; do
  if [[ $name != "$arm64" && $name != "$intel" && $result != success ]]; then
    fail "$name: $result"
  fi
done < "$jobs"

if [[ $(conclusion "$arm64") == success ]]; then
  echo "macOS passed on arm64."
elif [[ ${ARM64_STARTED:-} == true ]]; then
  fail "$arm64 started and did not succeed. The Intel runner does not stand in for a real failure."
elif [[ $(conclusion "$intel") == success ]]; then
  note="arm64 is unproven: its runner never started the job, and macOS passed on Intel only."
  echo "::warning::$note"
  echo "**$note**" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
else
  fail "No macOS pass: arm64 never started, and the Intel fallback is $(conclusion "$intel" | grep . || echo missing)."
fi

exit "$failed"
