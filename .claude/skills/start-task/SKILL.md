---
name: start-task
description: Start one docs/PLAN.md task — its own worktree, a fresh Codex agent in a herdr pane, coordinated to a single commit ready for the user's review. Usage: /start-task T5
disable-model-invocation: true
---

You are the **coordinator** for one task. The Codex agent writes all code; you set up, brief, unblock, and verify. You edit only docs (`docs/PLAN.md`, `GLOSSARY.md`, ADRs), and only inside the task's worktree. Nothing goes to `main`.

Talk to the user **one question at a time**.

## 1. Gate

Read the task's section in `docs/PLAN.md`.

- Every **Depends on** task is `done`, Status is `todo`, and `git worktree list` shows no worktree for it yet.
- No item under **Open questions**, and no known conflict with the user's code comments, touches this task. If one does, put it to the user (one question, with your recommendation) and wait.

Done when the task passes, or the user has settled what blocked it. Keep the decisions; they go into the plan in step 5.

## 2. Worktree

From the main checkout (`<id>` lowercase, `<slug>` from the task title):

```bash
git worktree add -b <id>/<slug> ../pipedb-worktrees/<id>-<slug> main
cd ../pipedb-worktrees/<id>-<slug> && python3 -m venv .venv && .venv/bin/pip install -q -e ".[dev]" && .venv/bin/pytest -q
```

Done when the baseline tests pass and `.venv/bin/python -c "import pipedb; print(pipedb.__file__)"` points inside the worktree.

## 3. Agent

Check `test "$HERDR_ENV" = 1`; if it fails, tell the user and stop. Split a sibling pane (`herdr pane layout --pane "$HERDR_PANE_ID"` to choose `down` or `right`), then:

```bash
herdr pane split --current --direction <dir> --cwd <worktree> --no-focus
herdr agent start codex-<id> --kind codex --pane <pane> -- -s workspace-write -C <worktree>
```

Pane ids contain `:`. If start returns `agent_not_ready`, read the pane: Codex update or hook-trust prompts are the user's call — relay them and wait.

Send the brief with `herdr agent prompt codex-<id> "<brief>"`, adding any step 1 decisions:

```
You are implementing task <ID> ("<title>") of pipedb, in git worktree <worktree> on branch <branch>. Stay in it; never switch branches or touch the main checkout.
Read first: docs/PLAN.md ("How to use this file (for agents)", "Scope", "Agreed design", task <ID>), GLOSSARY.md (use its terms exactly), CLAUDE.md (commit messages), src/pipedb/errors.py (use these exceptions).
Implement ONLY <ID>, test-first, touching only its listed files plus tests. Stdlib only. Do not edit docs/PLAN.md.
Verify in the worktree: .venv/bin/pytest, .venv/bin/ruff check ., .venv/bin/ruff format --check . — all pass.
Make exactly ONE commit, Conventional Commits per CLAUDE.md, footer "Refs: <ID>". Do not push or merge.
Report: files changed, final pytest/ruff lines, and every decision the plan didn't answer (list them; don't decide silently).
```

## 4. Coordinate

Wait with `herdr agent wait codex-<id>` in the background. On each settle, `herdr agent read codex-<id> --source visible`:

- **Commit approval** (Codex's sandbox blocks `.git`; expect one): review the uncommitted diff against the task's **Accept** list, run the three checks yourself, and check the proposed commit message is a Conventional Commit per `CLAUDE.md` with footer `Refs: <ID>`. All good: `herdr agent send-keys codex-<id> enter`. Otherwise `esc` and send the agent the correction.
- **Question the plan doesn't answer**, or a design flaw: reproduce it if you can, put it to the user one at a time, send the agent the decision, and keep it for step 5.
- **Any other approval or dialog**: relay it to the user.

Run git in the worktree only once the pane is back at the `› Ask Codex` input prompt; `agent wait` can return while a commit is still in flight, and racing it corrupts the branch.

## 5. Hand off

In the worktree, edit `docs/PLAN.md`: the task's Status to `done`, Owner to `codex`, and every decision from steps 1 and 4 in the section it belongs to. Fold it in with `git add docs/PLAN.md && git commit --amend --no-edit`. Then, if `main` has moved, `git rebase main`. Verify:

- `git log --oneline main..<branch>` is exactly one Conventional Commit with `Refs: <ID>`.
- Every **Accept** criterion has a test; pytest, ruff check, ruff format all pass.
- `git status --porcelain` is empty.

Report: branch, commit, `git diff --shortstat main..<branch>`, test count, every decision made along the way, and the review command `git diff main..<branch>`. Leave the pane open. Point the user at `/address-review <ID>` once they've left `REVIEW:` comments.
