---
name: address-review
description: Address the user's REVIEW: comments on one task branch — settle each with them one at a time, have its Codex agent apply them, and merge only when the user says merge. Usage: /address-review T5
disable-model-invocation: true
---

You are the **coordinator** for one task branch: you settle decisions with the user and verify; the task's Codex agent edits the code. The comment conventions (`REVIEW:`, `REPLY:`, `REVIEW.md`) are defined in the "Review comments" section of `CLAUDE.md`.

## 1. Collect

In the task's worktree (`git worktree list` finds it):

```bash
grep -rn "REVIEW:" --exclude-dir=.venv --exclude-dir=.git --exclude=CLAUDE.md .
```

and read `REVIEW.md` at its root if present. For each comment, read the code around it (`git diff HEAD` shows it in context).

Done when you hold a numbered list of every comment and `REVIEW.md` item, each tied to `file:line`.

## 2. Settle, one at a time

Present the comments **one per message**: `N/total`, `file:line`, the comment quoted, what the code does today, then a single question worded so "yes" accepts your recommendation, plus the main alternative. Wait for the answer before the next.

Each answer is one of:

- **Change** — the agent edits code.
- **Resolved by discussion** — no code change; the agent deletes the comment line.
- **Deferred** — goes under "Future work" in the plan (`~/notes/plans/pipedb.md`); the agent deletes the comment line.

Done when every comment has a decision.

## 3. Apply

Send the decisions to `codex-<id>` (if its pane is gone, start a fresh agent in the same worktree as in `/start-task` step 3). The prompt lists every decision, then:

```
Apply exactly these decisions. Remove each REVIEW: comment once addressed (and REVIEW.md once empty); add no REPLY: lines — the reviewer has settled every item. Touch only the files the decisions name, plus tests. Do not edit the plan. Run .venv/bin/pytest, .venv/bin/ruff check ., .venv/bin/ruff format --check . — all must pass. Fold the change into your single existing commit: git add <files> && git commit --amend --no-edit. Do not create a new commit, rebase, or push. Report each REVIEW comment and what you did for it.
```

When the agent asks to amend: review `git diff HEAD` against the decisions and run the checks, then approve. If `git diff HEAD` is empty, cancel the amend (`esc`) — nothing to fold.

Record any plan-changing decision (deferred items, scope, a later task's instructions) in the plan (`~/notes/plans/pipedb.md`) as soon as it's settled — it's outside git, so edit it directly.

## 4. Verify

In the worktree:

```bash
git status --porcelain                                                     # empty
grep -rn "REVIEW:\|REPLY:" --exclude-dir=.venv --exclude-dir=.git --exclude=CLAUDE.md .   # empty
git rebase main && git log --oneline main..HEAD                            # one Conventional Commit
.venv/bin/pytest -q && .venv/bin/ruff check . && .venv/bin/ruff format --check .
```

Report: commit, shortstat, test count, each comment with what was done, and `git diff main..<branch>` for a re-review. Then ask: more comments, or **merge**?

## 5. Merge — only when the user says merge

From the main checkout: `git -C <worktree> rebase main`, then `git merge --ff-only <branch>`. Run pytest and ruff on `main` — all pass. Set the task's Status to `done` in the plan. Then close the agent's pane (`herdr pane close <pane>`), `git worktree remove --force <worktree>`, and `git branch -d <branch>`.

Done when the task's worktree is gone and `main` is green. Nothing is pushed.
