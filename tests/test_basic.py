import inspect
import json
import subprocess
import sys
from pathlib import Path

import pytest

import pipedb
from pipedb.core.database import Database as ConcreteDatabase
from pipedb.core.interface import Database


def test_version() -> None:
    assert pipedb.__version__ == "0.1.0"


def test_public_exports() -> None:
    from pipedb.errors import PipeDBError

    assert pipedb.Database is Database
    assert pipedb.errors.PipeDBError is PipeDBError
    assert set(pipedb.__all__) == {"Database", "connect", "errors", "open"}
    assert not hasattr(pipedb, "Part")
    assert inspect.signature(pipedb.open).return_annotation is Database


@pytest.mark.parametrize(
    "method",
    [
        "open",
        "create_table",
        "insert_from_statement",
        "insert_from_file",
        "close",
        "__enter__",
        "__exit__",
    ],
)
def test_database_protocol_signatures(method: str) -> None:
    assert inspect.signature(getattr(Database, method)) == inspect.signature(
        getattr(ConcreteDatabase, method)
    )


def test_public_api_round_trip(tmp_path: Path) -> None:
    csv_path = tmp_path / "events.csv"
    csv_path.write_text("ts,user,score\n2,bob,2.5\n3,charlie,3.0\n", encoding="utf-8")

    with pipedb.open(tmp_path) as db:
        create_id = db.create_table(
            "events", [("ts", "int"), ("user", "str"), ("score", "float")], ["ts"]
        )
        statement_id = db.insert_from_statement(
            "events", ["ts", "user", "score"], [(1, "ada", 1.5)]
        )
        csv_ids = db.insert_from_file("events", csv_path, chunk_size=1)

    assert len(csv_ids) == 2
    op_ids = [create_id, statement_id, *csv_ids]
    assert all(type(op_id) is int for op_id in op_ids)
    assert len(set(op_ids)) == len(op_ids)


def test_module_demo() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "pipedb", "demo"], capture_output=True, text=True, check=False
    )

    assert result.returncode == 0, result.stderr
    for name in ("catalog.jsonl", "log.jsonl", "parts.jsonl", "recovery.json"):
        assert f"== {name} ==" in result.stdout.splitlines()
    log = result.stdout.split("== log.jsonl ==\n", 1)[1].split("\n== ", 1)[0]
    records = [json.loads(line) for line in log.strip().splitlines()]
    assert any(record["status"] == "committed" for record in records)
    assert any((record.get("source") or {}).get("kind") == "csv" for record in records)
