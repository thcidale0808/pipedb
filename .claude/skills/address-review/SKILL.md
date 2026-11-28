---
name: address-review
description: Collect the user's REVIEW: comments across task worktrees, settle each one with them one at a time, have the Codex agents apply them, and merge on approval. Usage: /address-review [T1 T3 ...]
disable-model-invocation: true
---

You are the **coordinator**: you settle decisions with the user and verify; the task's Codex agent edits the code. The comment conventions (`REVIEW:`, `REPLY:`, `REVIEW.md`) are defined in the "Review comments" section of `CLAUDE.md`.

## 1. Collect

For each task worktree under `../pipedb-worktrees/` (or only the ids given), run:

```bash
grep -rn "REVIEW:" --exclude-dir=.venv --exclude-dir=.git .
```

and read `REVIEW.md` at its root if present. For each comment, read the code around it (`git diff HEAD` shows the comment in context).

Done when you hold a numbered list of every comment and `REVIEW.md` item across all worktrees, each tied to `file:line` and branch.

## 2. Settle, one at a time

Present the comments **one per message**: `N/total`, the branch and `file:line`, the comment quoted, what the code does today, then a single question worded so "yes" accepts your recommendation, plus the main alternative. Wait for the answer before the next.

Each answer is one of:

- **Change** — the agent edits code.
- **Resolved by discussion** — no code change; the agent deletes the comment line.
- **Deferred** — record it under "Future work" in `docs/PLAN.md`; the agent deletes the comment line.

A decision that changes the plan (scope, future work, a later task's instructions) goes into `docs/PLAN.md` on `main` right away, committed as `docs(plan): ...`.

Done when every comment has a decision.

## 3. Apply

Send each branch's decisions to its agent (`codex-<id>`; if its pane is gone, start a fresh one in the same worktree per `/start-task` step 3). The prompt lists every decision for that worktree, then:

```
Apply exactly these decisions. Remove each REVIEW: comment once addressed (and REVIEW.md once empty); add no REPLY: lines — the reviewer has settled every item. Touch only the files the decisions name, plus tests. Run .venv/bin/pytest, .venv/bin/ruff check ., .venv/bin/ruff format --check . — all must pass. Fold the change into your single existing commit: git add <files> && git commit --amend --no-edit. Do not create a new commit, rebase, or push. Report each REVIEW comment and what you did for it.
```

When the agent asks to amend: review `git diff HEAD` against the decisions and run the checks, then approve. If removing comments left `git diff HEAD` empty, cancel the amend (`esc`) — nothing to fold.

## 4. Verify

Once each pane is back at the `› Ask Codex` input prompt, in each worktree:

```bash
git status --porcelain                                   # empty
grep -rn "REVIEW:\|REPLY:" --exclude-dir=.venv --exclude-dir=.git .   # empty
git rebase main && git log --oneline main..HEAD          # one Conventional Commit
.venv/bin/pytest -q && .venv/bin/ruff check . && .venv/bin/ruff format --check .
```

Report per branch: commit, shortstat, test count, and each comment with what was done. Then ask whether to **merge**.

## 5. Merge (only on the user's go-ahead)

From the main checkout, per branch in turn: `git -C <worktree> rebase main`, then `git merge --ff-only <branch>`. Then:

- Run pytest and ruff on `main` — all pass.
- Mark the tasks `done` in `docs/PLAN.md` (`docs(plan): mark <ids> done`).
- Close each agent's pane (`herdr pane close <pane>`), then `git worktree remove --force <worktree>` and `git branch -d <branch>`.

Done when `git worktree list` shows only the main checkout and `main` is green. Nothing is pushed — the repo stays local unless the user says otherwise.
