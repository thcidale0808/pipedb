"""Record what Python pipedb does, as fixtures for the Rust tests to replay without Python.

After a change in behaviour, write them again with ``python -m tests.parity.golden``.
"""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

import pipedb

from . import test_sql as sql

FIXTURES = Path(__file__).parents[2] / "rust" / "tests" / "fixtures"


# The corpus starts with the setup, two statements for each WHERE clause and ORDER BY list, then
# the catalog and the other statements.
_CLAUSES = len(sql._SETUP) + 2 * len(sql._WHERE) + 2 * len(sql._ORDER_BY)
_RECORDED = _CLAUSES + len(sql._VIRTUAL) + len(sql._OTHER)


def build_sql(root):
    requests = [
        {"sql": statement, "params": params, "describe": describe}
        for statement, params in [*sql.corpus()[:_RECORDED], *sql._PARAMETERS]
        for describe in (True, False)
    ]
    with pipedb.open(root / "db") as db:
        return [
            {**request, "answer": json.loads(sql.masked(sql.answer(db, request)))}
            for request in requests
        ]


def build_demo(root):
    """The lines ``demo`` prints, with the JSON ones parsed and its temporary paths cut."""
    command = [sys.executable, "-m", "pipedb", "demo"]
    result = subprocess.run(command, capture_output=True, text=True, check=True, timeout=60)
    lines = []
    for line in result.stdout.splitlines():
        if line.startswith("{"):
            line = json.loads(line)
            if "path" in line.get("source", {}):
                line["source"]["path"] = Path(line["source"]["path"]).name
        lines.append(line)
    return lines


BUILDERS = {"sql": build_sql, "demo": build_demo}


def build(name):
    """A JSON list with one entry on each line, so that a diff stays small."""
    with tempfile.TemporaryDirectory() as directory:
        entries = BUILDERS[name](Path(directory).resolve())
    return "[\n" + ",\n".join(json.dumps(e, separators=(",", ":")) for e in entries) + "\n]\n"


if __name__ == "__main__":
    FIXTURES.mkdir(exist_ok=True)
    for name in sys.argv[1:] or BUILDERS:
        (FIXTURES / f"{name}.json").write_text(build(name), encoding="utf-8")
        print(name, (FIXTURES / f"{name}.json").stat().st_size)
