# Continuous integration

`.github/workflows/ci.yml` runs on every pull request and on every push to
`main`. Branch protection needs only its `CI passed` check.

1. The Linux jobs run first.
2. When they pass, one job, `macOS (arm64)`, runs the Rust tests, the Python
   and parity tests and both Apple builds.
3. GitHub sometimes has no arm64 runner to give and cancels the job before it
   starts. Then, and only then, `macOS (Intel fallback)` runs the same steps on
   `macos-15-intel`. A job that started and failed, timed out or was cancelled
   gets no fallback.

`CI passed` needs every Linux job to succeed and one of the two macOS jobs to
pass in full. A missing, skipped or cancelled job fails it. A pass that came
from Intel carries the warning **arm64 is unproven**: nothing has tested that
commit on arm64 yet. Re-running the failed jobs tries arm64 again.

Only superseded pull request runs are cancelled. Each commit on `main` keeps
its own run.

Publishing is stricter: it needs `macOS (arm64)` itself to have passed on the
released commit. See [releasing.md](releasing.md).

The rules are in `.github/scripts/ci_gate.sh`, and `ci_gate_test.sh` beside it
tests them.
