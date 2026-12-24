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

## Rust port

`rust/` holds a Rust port of pipedb. The Python package is the reference, so a change to its behaviour needs the same change in Rust.

```bash
cargo build --manifest-path rust/Cargo.toml    # build before pytest: tests/parity/ runs this binary
cargo test --manifest-path rust/Cargo.toml
cargo clippy --manifest-path rust/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path rust/Cargo.toml      # add --check to only check
```

The parity tests are skipped when the binary is not built, and test a stale one as it is.

`rust/tests/fixtures/` records what Python does, and `pytest` fails when it is out of date.
After a change in behaviour, record it again with `python -m tests.parity.golden`.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<scope>): <summary>

<body: why, not what — optional>

Refs: T3
```

- **type**: `feat`, `fix`, `refactor`, `test`, `docs`, `style`, `perf`, `build`, `ci`, `chore`
- **scope**: the module touched (`errors`, `types`, `jsonl`, `lock`, `encoding`, `system`, `part`, `db`, `create`, `insert`) or the doc (`plan`, `glossary`, `adr`, `claude`). Omit if it spans many.
- **summary**: imperative, lowercase, no trailing period, ≤ 72 chars.
- **footer**: `Refs: <task-id>` for work from the plan (`~/notes/plans/pipedb.md`, kept outside git). Breaking changes use `!` after the scope and a `BREAKING CHANGE:` footer.

Examples: `feat(jsonl): truncate torn tail before appending` · `docs(plan): mark T1, T3, T4 done`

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
