---
name: start-task
description: Start one or more docs/PLAN.md tasks — worktree per task, a fresh Codex agent in a herdr pane, coordinate it to a single reviewed commit. Usage: /start-task T5 [T2 ...]
disable-model-invocation: true
---

You are the **coordinator**. Codex agents write all code; you set up, brief, unblock, verify, and hand off. You edit only docs (`docs/PLAN.md`, `GLOSSARY.md`, ADRs, `CLAUDE.md`) — every change under `src/` or `tests/` goes through an agent.

Talk to the user **one question at a time**.

## 1. Gate

For each task id in the arguments, read its section in `docs/PLAN.md`.

- Every **Depends on** task is `done`, and Status is `todo`.
- No item under **Open questions**, and no known conflict with the user's code comments, touches this task. If one does, put it to the user (one question, with your recommendation) and wait.

Done when every requested task passes, or the user has settled what blocked it.

## 2. Worktree

From the main checkout, per task (`<id>` lowercase, `<slug>` from the task title):

```bash
git worktree add -b <id>/<slug> ../pipedb-worktrees/<id>-<slug> main
cd ../pipedb-worktrees/<id>-<slug> && python3 -m venv .venv && .venv/bin/pip install -q -e ".[dev]" && .venv/bin/pytest -q
```

Done when the worktree's baseline tests pass and `python -c "import pipedb; print(pipedb.__file__)"` from its venv points inside the worktree.

## 3. Agent

Check `test "$HERDR_ENV" = 1`; if it fails, tell the user and stop. Split a sibling pane (`herdr pane layout --pane "$HERDR_PANE_ID"` to pick `down` vs `right`; keep columns usable when starting several), then:

```bash
herdr pane split --current --direction <dir> --cwd <worktree> --no-focus
herdr agent start codex-<id> --kind codex --pane <pane> -- -s workspace-write -C <worktree>
```

Pane ids contain `:` — never split loop records on `:`. If start returns `agent_not_ready`, read the pane: Codex update or hook-trust prompts are the user's call — relay them and wait.

Send the brief with `herdr agent prompt codex-<id> "<brief>"`:

```
You are implementing task <ID> ("<title>") of pipedb, in git worktree <worktree> on branch <branch>. Stay in it; never switch branches or touch the main checkout.
Read first: docs/PLAN.md ("How to use this file (for agents)", "Scope", "Agreed design", task <ID>), GLOSSARY.md (use its terms exactly), CLAUDE.md (commit messages), src/pipedb/errors.py (use these exceptions).
Implement ONLY <ID>, test-first, touching only its listed files plus tests. Stdlib only. Do not edit docs/PLAN.md.
Verify in the worktree: .venv/bin/pytest, .venv/bin/ruff check ., .venv/bin/ruff format --check . — all pass.
Make exactly ONE commit, Conventional Commits per CLAUDE.md, footer "Refs: <ID>". Do not push or merge.
Report: files changed, final pytest/ruff lines, and every decision the plan didn't answer (list them; don't decide silently).
```

Add any decisions from step 1 the plan doesn't yet reflect.

## 4. Coordinate

Wait with `herdr agent wait codex-<id>` in the background. On each settle, `herdr agent read codex-<id> --source visible`:

- **Commit approval** (Codex's sandbox blocks `.git`; expect one per task): review the uncommitted diff against the task's **Accept** list, run the three checks yourself, then `herdr agent send-keys codex-<id> enter`.
- **Question the plan doesn't answer** or a design flaw: reproduce it if you can, put it to the user one at a time, update `docs/PLAN.md` with the decision (commit `docs(plan): ...`), then send the agent the decision.
- **Any other approval or dialog**: relay it to the user.

Run git commands in an agent's worktree only once its pane is back at the `› Ask Codex` input prompt; `agent wait` can return while a commit is still in flight, and racing it corrupts the branch.

## 5. Hand off

Mark the task `in-review` in `docs/PLAN.md` on `main` (`docs(plan): start review of <ID>`), then rebase the branch onto it (`git rebase main` in the worktree) so its diff against `main` shows only the task. Verify:

- `git log --oneline main..<branch>` is exactly one Conventional Commit with `Refs: <ID>`.
- Every **Accept** criterion has a test; pytest, ruff check, ruff format all pass.
- The worktree is clean.

Report per task: branch, commit, `git diff --shortstat main..<branch>`, test count, anything you fixed or decided along the way, and the review command `git diff main..<branch>`. Point the user at `/address-review` once they've left `REVIEW:` comments, or say **merge**.
