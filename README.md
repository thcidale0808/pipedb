# pipedb

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Development

```bash
pytest           # run tests
ruff check .     # lint
ruff format .    # format
python -m pipedb # run
```
