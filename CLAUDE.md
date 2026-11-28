# pipedb

Python package using a `src/` layout. Code lives in `src/pipedb/`, tests in `tests/`.

## Commands

```bash
source .venv/bin/activate
pip install -e ".[dev]"   # install with dev tools
pytest                     # run tests
ruff check .               # lint
ruff format .              # format
```

Run `pytest` and `ruff check .` before saying a change is done.

## Review comments (`REVIEW:`)

The human reviews changes in lazygit and leaves feedback as code comments that start with `REVIEW:`:

```python
# REVIEW: this swallows the exception, log it and re-raise
```

The comment uses the file's comment syntax (`#`, `//`, `--`, `<!-- -->`, ...) and sits on its own line directly **above** the line it refers to. Whole-change feedback may also be in a `REVIEW.md` file at the repo (or worktree) root.

When asked to address review comments:

1. Find every comment: `grep -rn "REVIEW:" --exclude-dir=.venv --exclude-dir=.git --exclude=CLAUDE.md .` and read `REVIEW.md` if it exists.
2. Fix each one. The comment applies to the line directly below it and the code around it.
3. Remove each `REVIEW:` comment once it is addressed. Delete `REVIEW.md` once all its items are done.
4. If a comment is unclear or you disagree with it, leave it in place, add a reply on the next line starting with `REPLY:`, and mention it in your summary.
5. Never add `REVIEW:` comments yourself; that prefix is reserved for the human reviewer.
6. In your summary, list each comment and what you changed for it.
