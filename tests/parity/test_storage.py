"""The Python and Rust storage cores behave alike and share data directories.

Both are driven by the same commands, those of ``pipedb storage``, and answer in its form.
"""

import json
import random
import shutil
import struct
import subprocess
import zlib
from pathlib import Path

import pytest

import pipedb
from pipedb.core import part, system
from pipedb.errors import CsvInsertError, PipeDBError

ENGINES = ["python", "rust"]
CRASH_STATUS = 86


class SimulatedCrash(BaseException):
    """Bypass the operation's exception cleanup."""


class PythonEngine:
    """Run commands on the Python implementation."""

    def __init__(self, data_dir):
        self.db = None
        self.opened = self._reply(lambda: setattr(self, "db", pipedb.open(data_dir)))

    def run(self, command):
        return self._reply(lambda: self._run(command))

    def _run(self, command):
        match command:
            case {"op": "create_table", "name": name, "columns": columns, "sort_key": sort_key}:
                return self.db.create_table(name, [tuple(column) for column in columns], sort_key)
            case {"op": "insert", "table": table, "columns": columns, "rows": rows}:
                return self.db.insert_from_statement(table, columns, rows)
            case {"op": "insert_csv", "table": table, "path": path}:
                chunk_size = command.get("chunk_size", 10_000)
                return self.db.insert_from_file(table, path, chunk_size=chunk_size)
            case {"op": "scan", "table": table}:
                return [list(row) for row in self.db.scan(table, command.get("columns"))]
            case _:
                raise AssertionError(f"Unknown command {command}")

    @staticmethod
    def _reply(action):
        try:
            return {"ok": action()}
        except (PipeDBError, OSError, ValueError, KeyError) as error:
            csv = None
            if isinstance(error, CsvInsertError):
                csv = {"op_ids": error.op_ids, "chunk": error.chunk, "row": error.row}
            known = isinstance(error, PipeDBError)
            message = error.message if known else str(error)
            return {
                "error": {"code": error.code if known else None, "message": message, "csv": csv}
            }

    def crash(self, command, step, nth, monkeypatch):
        """Run ``command`` up to the ``nth`` time it reaches ``step``, then close."""
        target, name = {
            "log.start": (system.OperationLog, "start"),
            "catalog.add_table": (system.Catalog, "add_table"),
            "mkdir": (Path, "mkdir"),
            "recovery.start": (system._RecoveryFile, "start"),
            "recovery.add_part": (system._RecoveryFile, "add_part"),
            "parts.add_part": (system.PartRegistry, "add_part"),
            "write_column": (part, "write_column"),
            "Part.write": (part.Part, "write"),
            "parts.set_active": (system.PartRegistry, "set_active"),
            "recovery.clear": (system._RecoveryFile, "clear"),
        }[step]
        original = getattr(target, name)
        reached = []

        def interrupted(*args, **kwargs):
            counts = {
                "mkdir": lambda: args[0].name == "parts",
                "parts.set_active": lambda: args[2],
            }.get(step, lambda: True)()
            reached.extend([None] if counts else [])
            crash = counts and len(reached) == nth
            if crash and step == "recovery.clear":  # before it clears anything
                raise SimulatedCrash
            result = original(*args, **kwargs)
            if crash:
                raise SimulatedCrash
            return result

        with monkeypatch.context() as patch:
            patch.setattr(target, name, interrupted)
            with pytest.raises(SimulatedCrash):
                self._run(command)
        self.close()

    def close(self):
        if self.db is not None:
            self.db.close()


class RustEngine:
    """Run commands on the Rust binary, in a process that holds the data directory lock."""

    def __init__(self, binary, data_dir):
        self.process = subprocess.Popen(
            [binary, "storage", data_dir],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            encoding="utf-8",
        )
        self.opened = self._read()

    def _read(self):
        line = self.process.stdout.readline()
        assert line, f"the Rust process ended with status {self.process.wait()}"
        return json.loads(line)

    def _send(self, command):
        self.process.stdin.write(json.dumps(command) + "\n")
        self.process.stdin.flush()

    def run(self, command):
        self._send(command)
        return self._read()

    def crash(self, command, step, nth, monkeypatch):
        self._send(command | {"crash": {"step": step, "nth": nth}})
        assert self.process.wait(timeout=30) == CRASH_STATUS
        self.close()

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=30)
        self.process.stdout.close()


@pytest.fixture
def start(rust_binary):
    """Return a function that opens a data directory with one of the implementations."""
    engines = []

    def start_engine(kind, data_dir):
        engine = PythonEngine(data_dir) if kind == "python" else RustEngine(rust_binary, data_dir)
        engines.append(engine)
        return engine

    yield start_engine
    for engine in engines:
        engine.close()


def canonical(value):
    """Text that tells apart 1, 1.0 and true, which compare equal in Python."""
    return json.dumps(value, sort_keys=True)


def normalized(reply, data_dir):
    """A reply that does not depend on where the data directory is."""
    return canonical(reply).replace(str(data_dir), "<DIR>")


def run_all(start, kind, data_dir, commands):
    """Open, run the commands and close; return every reply."""
    engine = start(kind, data_dir)
    replies = [engine.opened]
    if "ok" in engine.opened:
        replies += [engine.run(command) for command in commands]
    engine.close()
    return [normalized(reply, data_dir) for reply in replies]


def snapshot(data_dir):
    """Every file and directory, with JSON parsed and column payloads decompressed."""
    contents = {}
    for path in sorted(data_dir.rglob("*")):
        name = path.relative_to(data_dir).as_posix()
        if path.is_dir():
            contents[name] = None
        elif path.suffix == ".jsonl":
            *lines, tail = path.read_bytes().split(b"\n")
            contents[name] = ([canonical(json.loads(line)) for line in lines], tail)
        elif path.name == "recovery.json":
            contents[name] = canonical(json.loads(path.read_bytes()))
        elif path.suffix == ".col":
            data = path.read_bytes()
            contents[name] = (data[:14], zlib.decompress(data[14:]))
        else:
            contents[name] = path.read_bytes()
    return contents


def create(name, columns, sort_key):
    return {"op": "create_table", "name": name, "columns": columns, "sort_key": sort_key}


def insert(table, columns, rows):
    return {"op": "insert", "table": table, "columns": columns, "rows": rows}


def insert_csv(path, chunk_size=10_000, table="events"):
    return {"op": "insert_csv", "table": table, "path": str(path), "chunk_size": chunk_size}


def scan(table="events", columns=None):
    return {"op": "scan", "table": table, "columns": columns}


EVENTS = create(
    "events",
    [["ts", "int"], ["user", "str"], ["score", "float"], ["ok", "bool"]],
    ["user", "ts"],
)
COLUMNS = ["ts", "user", "score", "ok"]
CSV = (
    "score,ts,ok,user\n"
    '1.5, 7 ,TRUE,"mul\nti, ""quoted"""\n'
    "-0.0,1_000,false,é🙂\r\n"
    "1e16,١٢,False,bob\n"
    " 1_0.5e-7 ,-9223372036854775808,true,bob\n"
    "5,9223372036854775807,true, padded \n"
)


@pytest.fixture
def workload(tmp_path):
    """Commands that write every column type, by statement and CSV, over several Parts."""
    path = tmp_path / "events.csv"
    path.write_bytes(CSV.encode())
    return [
        EVENTS,
        create("empty", [["id", "int"]], ["id"]),
        insert(
            "events",
            ["user", "ok", "score", "ts"],
            [["zed", True, 3, 2], ["", False, 1e-7, 2], ["zed", False, -0.0, 1]],
        ),
        insert_csv(path, chunk_size=2),
        insert("events", COLUMNS, [[-5, "bob", 1.7976931348623157e308, False]]),
        scan(),
        scan(columns=["score", "ok"]),
        scan("empty"),
    ]


def test_both_write_the_same_directory_and_replies(start, tmp_path, workload):
    replies, snapshots = [], []
    for kind in ENGINES:
        data_dir = tmp_path / kind
        replies.append(run_all(start, kind, data_dir, workload))
        snapshots.append(snapshot(data_dir))

    assert replies[0] == replies[1]
    assert all('"ok"' in reply for reply in replies[0])
    assert snapshots[0] == snapshots[1]


@pytest.mark.parametrize(("writer", "reader"), [ENGINES, ENGINES[::-1]])
def test_each_reads_and_extends_the_others_directory(start, tmp_path, workload, writer, reader):
    data_dir = tmp_path / "db"
    written = run_all(start, writer, data_dir, workload)
    before = snapshot(data_dir)
    scans = [command for command in workload if command["op"] == "scan"]

    assert run_all(start, reader, data_dir, scans) == [written[0], *written[-len(scans) :]]
    assert snapshot(data_dir) == before

    more = [insert("events", COLUMNS, [[1, "new", 1, True]]), create("late", [["a", "str"]], ["a"])]
    extended = run_all(start, reader, data_dir, [*more, scan()])
    assert run_all(start, writer, data_dir, [scan()])[-1] == extended[-1]


CREATE_STEPS = ["log.start", "catalog.add_table", "mkdir"]
INSERT_STEPS = [
    "recovery.start",
    "log.start",
    "recovery.add_part",
    "parts.add_part",
    "write_column",
    "Part.write",
    "parts.set_active",
    "recovery.clear",
]
CRASHES = [("create", step, 1) for step in CREATE_STEPS]
CRASHES += [("insert", step, 1) for step in INSERT_STEPS]
CRASHES += [("csv", "parts.set_active", 2), ("csv", "write_column", 3)]


@pytest.mark.parametrize(("operation", "step", "nth"), CRASHES)
def test_each_recovers_the_others_crash(start, tmp_path, monkeypatch, operation, step, nth):
    csv_path = tmp_path / "events.csv"
    csv_path.write_text("ts,user,score,ok\n1,a,1,true\n2,b,2,false\n3,c,3,true\n")
    row = [[4, "d", 4, True]]
    setup = [] if operation == "create" else [EVENTS, insert("events", COLUMNS, row)]
    command = {
        "create": EVENTS,
        "insert": insert("events", COLUMNS, row),
        "csv": insert_csv(csv_path, chunk_size=1),
    }[operation]
    retry = [command if operation == "create" else insert("events", COLUMNS, row), scan()]

    crashed = {}
    for crasher in ENGINES:
        data_dir = tmp_path / crasher
        engine = start(crasher, data_dir)
        for step_command in setup:
            assert "ok" in engine.run(step_command)
        engine.crash(command, step, nth, monkeypatch)
        crashed[crasher] = data_dir
    assert snapshot(crashed["python"]) == snapshot(crashed["rust"])

    outcomes = []
    for crasher in ENGINES:
        for recoverer in ENGINES:
            data_dir = tmp_path / f"{crasher}-{recoverer}"
            shutil.copytree(crashed[crasher], data_dir)
            run_all(start, recoverer, data_dir, [])
            recovered = snapshot(data_dir)
            replies = run_all(start, recoverer, data_dir, retry)
            assert all('"ok"' in reply for reply in replies)
            outcomes.append((recovered, replies, snapshot(data_dir)))
    assert all(outcome == outcomes[0] for outcome in outcomes)


@pytest.mark.parametrize("filename", ["catalog.jsonl", "log.jsonl", "parts.jsonl"])
def test_both_drop_a_torn_tail(start, tmp_path, filename):
    base = tmp_path / "base"
    run_all(start, "python", base, [EVENTS, insert("events", COLUMNS, [[1, "a", 1, True]])])
    with (base / "_system" / filename).open("ab") as file:
        file.write(b'{"torn":')
    commands = [
        scan(),
        insert("events", COLUMNS, [[2, "b", 2, True]]),
        create("t", [["a", "int"]], ["a"]),
    ]

    results = []
    for kind in ENGINES:
        data_dir = tmp_path / kind
        shutil.copytree(base, data_dir)
        results.append((run_all(start, kind, data_dir, commands), snapshot(data_dir)))
    assert results[0] == results[1]


@pytest.mark.parametrize(("holder", "other"), [ENGINES, ENGINES[::-1]])
def test_the_lock_excludes_the_other(start, tmp_path, holder, other):
    held = start(holder, tmp_path)
    assert held.opened == {"ok": None}

    refused = start(other, tmp_path).opened
    assert refused["error"]["code"] == "LOCKED"
    assert refused == start(holder, tmp_path).opened

    held.close()
    assert start(other, tmp_path).opened == {"ok": None}


def compare(start, tmp_path, commands, setup=(EVENTS,)):
    """Run the same commands on each, in its own directory, and compare replies and files."""
    results = []
    for kind in ENGINES:
        data_dir = tmp_path / kind
        replies = run_all(start, kind, data_dir, [*setup, *commands])
        results.append((replies, snapshot(data_dir)))
    for python, rust in zip(results[0][0], results[1][0], strict=True):
        assert rust == python
    assert results[0][1] == results[1][1]
    return results[0][0]


NAMES = ["", "1a", "a-b", "it's", "\"q\" 'q'", "a\\b", "a\n\t\r\x00\x7f", "café 🐍\xa0\u2028\ue000"]


def test_invalid_statements_fail_alike(start, tmp_path):
    ints = [["a", "int"]]
    good = [1, "a", 1, True]
    commands = [
        *(create(name, ints, ["a"]) for name in NAMES),
        *(create("t", [[name, "int"]], ["a"]) for name in NAMES),
        *(create("t", [["a", name]], ["a"]) for name in NAMES),
        *(create("t", ints, [name]) for name in NAMES),
        create("t", ints, []),
        create("t", ints, ["b"]),
        create("t", ints, ["a", "a"]),
        create("t", [["a", "int"], ["a", "str"]], ["a"]),
        create("t", [], ["a"]),
        create("events", ints, ["a"]),
        *(insert(name, ["a"], [[1]]) for name in NAMES),
        scan("missing"),
        scan(columns=[]),
        scan(columns=["nope"]),
        scan(columns=["ts", "ts"]),
        insert("events", ["ts"], [[1]]),
        insert("events", [*COLUMNS, "ts"], [good]),
        insert("events", ["ts", "ts", "user", "score"], [good]),
        insert("events", COLUMNS, []),
        *(insert("events", COLUMNS, [good, row]) for row in ["xy", 5, 1.5, None, True, {}, [1]]),
    ]
    # One bad value for each column type.
    for index, values in enumerate(
        [
            [None, "1", 1.0, True, 2**63, -(2**63) - 1, 10**30, [1], {}],
            [None, 1, 1.5, False, [], {}],
            [None, "1", True, 10**400, -(10**400), [], {}],
            [None, 0, 1, "true", 1.0],
        ]
    ):
        for value in values:
            row = list(good)
            row[index] = value
            commands.append(insert("events", COLUMNS, [row]))
    # Accepted: an int for a float column, rounded as float() rounds it.
    commands += [insert("events", COLUMNS, [[1, "a", 2**64 + 2049, True]]), scan()]

    compare(start, tmp_path, commands)


FIELDS = [
    "", " ", "12", " 12 ", "+12", "-0", "007", "1_000", "1__000", "_1", "1_", "١٢", "１２", "𝟗",
    "\x0b12\x0c", "\x1c12", "\x8512\u3000", "12\x00", "1.0", ".5", "5.", "1._5", "1e1_0", "1_e5",
    "0x1f", "- 1", "nan", "-NaN", "inf", "-Infinity", "1e999", "1e-999", "9223372036854775807",
    "9223372036854775808", "-9223372036854775809", "9" * 4300, "9" * 4301, "true", "tRuE",
    "FALSE", " true", "yes", "1", "ＴＲＵＥ", "it's", "２.５",
]  # fmt: skip


@pytest.mark.parametrize("column_type", ["int", "float", "str", "bool"])
def test_csv_fields_parse_alike(start, tmp_path, column_type):
    commands = []
    for index, field in enumerate(FIELDS):
        path = tmp_path / f"{index}.csv"
        quoted = field.replace('"', '""')
        path.write_bytes(f'v,k\n"{quoted}",1\n'.encode())
        commands.append(insert_csv(path, table="t"))
    setup = [create("t", [["v", column_type], ["k", "int"]], ["k"])]

    replies = compare(start, tmp_path, [*commands, scan("t")], setup)

    assert any('"ok": [' in reply for reply in replies[2:-1])


def csv_files():
    """CSV contents that fail, or nearly fail, in the reader or in a Chunk."""
    header = b"ts,user,score,ok\n"
    row = b"1,a,1,true\n"
    yield from [
        b"",
        b"\n",
        b"ts,user\n",
        b"ts,user,score,ok,x\n",
        b"ts,user,score,score\n",
        b"\xef\xbb\xbf" + header + row,
        header,
        header[:-1],
        header + b"\n" + row,
        header + row * 5 + b"bad,a,1,true\n" + row,
        header + row * 4 + b"1,a\n",
        header + row * 3 + b'1,"unterminated,1,true\n',
        header + row + b'1,"a",1,true',
        header + row + b'1,a"b,1,true\n',
        header + row + b'1,"a"b,1,true\n',
        header + row + b"1,a\x00,1,true\r2,b,2,true\r\n3,c,3,true\n",
        header + row * 2 + b"1,a,1,true\r\r\n",
        header + row + b"1," + b"x" * 131_072 + b",1,true\n",
        header + row + b"1," + b"x" * 131_073 + b",1,true\n",
        header + row + "1,{},1,true\n".format("é" * 131_072).encode(),
        b"ts,user,score," + b"x" * 140_000 + b"\n",
        b"ts,us\xffer,score,ok\n",
        header + row + b"1,\xff,1,true\n",
        header + row + b"1,\xc3",
    ]
    # Python reads 8192 bytes at a time, and a block with bad UTF-8 fails before its rows.
    rows = header + row * 2000
    for offset in [100, 8191, 8192, 8193, 16_383, 16_384, 20_000]:
        yield rows[:offset] + b"\xff" + rows[offset:]
    # Line endings and characters split between two blocks.
    for padding in range(4):
        filler = b"1," + b"a" * (8192 - len(header) - 12 - padding) + b",1,true\r\n"
        yield header + filler + "2,é🙂,2,false\r\n".encode() * 3


@pytest.mark.parametrize("chunk_size", [1, 3, 700])
def test_csv_failures_report_the_same_chunk(start, tmp_path, chunk_size):
    commands = []
    for index, contents in enumerate(csv_files()):
        path = tmp_path / f"{index}.csv"
        path.write_bytes(contents)
        # A small Chunk size over a long file would write thousands of Parts.
        size = chunk_size if len(contents) < 1000 else max(chunk_size, 300)
        commands.append(insert_csv(path, chunk_size=size))
    commands += [
        insert_csv(tmp_path / "missing.csv"),
        insert_csv(tmp_path),
        insert_csv(tmp_path / "0.csv", chunk_size=0),
        insert_csv(tmp_path / "0.csv", chunk_size=-1),
        insert_csv(tmp_path / "0.csv", table="missing"),
        scan(),
    ]

    compare(start, tmp_path, commands)


def test_random_csv_text_parses_alike(start, tmp_path):
    random_text = random.Random(1)
    commands = []
    for index in range(300):
        body = "".join(random_text.choices('a1,"\r\n ', k=random_text.randrange(1, 25)))
        path = tmp_path / f"{index}.csv"
        path.write_bytes(f"v,w\n{body}".encode())
        commands += [insert_csv(path, chunk_size=2, table="t"), scan("t")]

    compare(start, tmp_path, commands, [create("t", [["v", "str"], ["w", "str"]], ["v", "w"])])


def test_missing_and_unusable_paths_fail_alike(start, tmp_path):
    def results(kind):
        root = tmp_path / kind
        root.mkdir()
        (root / "file").write_text("")
        (root / "blocked").mkdir()
        (root / "blocked" / "_system").write_text("")
        return [
            run_all(start, kind, path, [])[0].replace(str(root), "<ROOT>")
            for path in [root / "file", root / "file" / "below", root / "blocked"]
        ]

    assert results("rust") == results("python")


def replace_json(data_dir, name, change):
    """Rewrite the records of a System Table."""
    path = data_dir / "_system" / name
    records = [json.loads(line) for line in path.read_bytes().splitlines()]
    records = [change(record) for record in records]
    path.write_text("".join(json.dumps(record) + "\n" for record in records))


def add_line(data_dir, name, line):
    with (data_dir / "_system" / name).open("ab") as file:
        file.write(line + b"\n")


def recovery(data_dir, state):
    (data_dir / "_system" / "recovery.json").write_bytes(state)


def pending(data_dir, entry_log=0):
    state = {"next_op_id": 9, "next_part_id": 9, "entries": {"8": {"log": entry_log, "parts": {}}}}
    recovery(data_dir, json.dumps(state).encode())


def edit(changes):
    return lambda record: record | {k: v for k, v in changes.items() if k in record}


FIRST_PART = Path("tables/events/parts/000000000001")
CORRUPTIONS = {
    **{
        f"{name} {line!r}": lambda d, name=name, line=line: add_line(d, name, line)
        for name in ["catalog.jsonl", "log.jsonl", "parts.jsonl"]
        for line in [b"nope", b"[]", b"", b"{}", b'{"op_id":NaN}', b'\xff', b'{"a":1}x']
    },
    **{
        f"{name} id {value}": lambda d, name=name, key=key, value=value: add_line(
            d, name, f'{{"{key}": {value}}}'.encode()
        )
        for name, key in [("catalog.jsonl", "table"), ("log.jsonl", "op_id"),
                          ("parts.jsonl", "part_id")]
        for value in ['""', "0", "-1", "1.0", "true", "null", '"000000000000"', '"1"']
    },
    "no recovery": lambda d: (d / "_system/recovery.json").unlink(),
    **{
        f"recovery {state!r}": lambda d, state=state: recovery(d, state)
        for state in [
            b"", b"{", b"\xff", b"[]", b"{}",
            b'{"next_op_id":0,"next_part_id":1,"entries":{}}',
            b'{"next_op_id":1.0,"next_part_id":1,"entries":{}}',
            b'{"next_op_id":1,"next_part_id":true,"entries":{}}',
            b'{"next_op_id":1,"next_part_id":1}',
            b'{"next_op_id":1,"next_part_id":1,"entries":[]}',
            *(
                b'{"next_op_id":1,"next_part_id":1,"entries":{%s}}' % entry
                for entry in [
                    b'"0":{"log":0,"parts":{}}', b'"x":{"log":0,"parts":{}}', b'"1":[]',
                    b'"1":{"parts":{}}', b'"1":{"log":-1,"parts":{}}', b'"1":{"log":0}',
                    b'"1":{"log":0,"parts":{"1":0}}',
                    b'"1":{"log":0,"parts":{"000000000001":-1}}',
                ]
            ),
        ]
    },
    "bad line after a recovery offset": lambda d: (
        pending(d), add_line(d, "log.jsonl", b"nope")
    ),
    "recovery offset inside a line": lambda d: pending(d, entry_log=3),
    "exhausted Part IDs": lambda d: recovery(
        d, b'{"next_op_id":9,"next_part_id":1000000000000,"entries":{}}'
    ),
    "unknown column type": lambda d: replace_json(
        d, "catalog.jsonl", edit({"columns": [["ts", "integer"]]})
    ),
    "non-string column name": lambda d: replace_json(
        d, "catalog.jsonl",
        edit({"columns": [[1, "int"], ["user", "str"], ["score", "float"], ["ok", "bool"]]}),
    ),
    "no columns key": lambda d: replace_json(
        d, "catalog.jsonl", lambda r: {k: v for k, v in r.items() if k != "columns"} | {"x": 1}
    ),
    "part without path": lambda d: replace_json(
        d, "parts.jsonl", lambda r: {k: v for k, v in r.items() if k != "path"}
    ),
    "wrong row count": lambda d: replace_json(d, "parts.jsonl", edit({"row_count": 7})),
    "missing column file": lambda d: (d / FIRST_PART / "ts.col").unlink(),
    "column file is a directory": lambda d: (
        (d / FIRST_PART / "ts.col").unlink(), (d / FIRST_PART / "ts.col").mkdir()
    ),
    "missing Part": lambda d: shutil.rmtree(d / FIRST_PART),
    **{
        f"{name} is a directory": lambda d, name=name: (
            (d / "_system" / name).unlink(),
            (d / "_system" / name).mkdir(),
        )
        for name in ["catalog.jsonl", "log.jsonl", "parts.jsonl", "recovery.json"]
    },
    "LOCK is a directory": lambda d: ((d / "LOCK").unlink(), (d / "LOCK").mkdir()),
}  # fmt: skip


@pytest.fixture(scope="module")
def base_directory(tmp_path_factory):
    base = tmp_path_factory.mktemp("base")
    with pipedb.open(base) as db:
        db.create_table("events", [tuple(column) for column in EVENTS["columns"]], ["user", "ts"])
        db.insert_from_statement("events", COLUMNS, [(1, "a", 1.0, True), (2, "b", 2.0, False)])
        db.insert_from_statement("events", COLUMNS, [(3, "a", 1.5, True)])
    return base


@pytest.mark.parametrize("name", CORRUPTIONS)
def test_corruption_is_reported_alike(start, tmp_path, base_directory, name):
    commands = [
        scan(),
        insert("events", COLUMNS, [[9, "z", 9, True]]),
        create("other", [["a", "int"]], ["a"]),
        scan(),
    ]
    results = []
    for kind in ENGINES:
        data_dir = tmp_path / kind
        shutil.copytree(base_directory, data_dir)
        CORRUPTIONS[name](data_dir)
        results.append(run_all(start, kind, data_dir, commands))

    assert results[1] == results[0]


def column_header(code, count, magic=b"PDBC", version=1):
    return struct.pack("<4sBBQ", magic, version, code, count)


def corrupt_columns(original):
    """Damaged versions of one column file holding ``original``."""
    empty = zlib.compress(b"")
    yield from [
        b"",
        column_header(1, 0)[:-1],
        column_header(1, 0, magic=b"FAIL") + empty,
        column_header(1, 0, version=2) + empty,
        column_header(5, 0) + empty,
        column_header(1, 0),
        column_header(1, 2) + empty[:-1],
        column_header(1, 2) + empty[:-1] + b"\x00",
        column_header(1, 2) + zlib.compress(struct.pack("<qq", 1, 2)) + b"extra",
        column_header(1, 2**63) + zlib.compress(struct.pack("<qq", 1, 2)),
        column_header(1, 1) + zlib.compress(struct.pack("<qq", 1, 2)),
        column_header(2, 2) + zlib.compress(struct.pack("<dd", 1, float("inf"))),
        column_header(3, 2) + zlib.compress(struct.pack("<I", 0)),
        column_header(3, 1) + zlib.compress(struct.pack("<I", 1)),
        column_header(3, 2) + zlib.compress(struct.pack("<I", 1) + b"\xff" + bytes(4)),
        column_header(3, 1) + zlib.compress(struct.pack("<I", 0) + b"x"),
        column_header(4, 2) + zlib.compress(b"\x01\x02"),
        column_header(1, 2) + b"\x78\x20\x00\x00\x00\x01",  # asks for a preset dictionary
    ]
    noise = random.Random(2)
    for _ in range(300):
        data = bytearray(original)
        match noise.randrange(3):
            case 0:
                del data[noise.randrange(len(data)) :]
            case 1:
                data[noise.randrange(14, len(data))] ^= 1 << noise.randrange(8)
            case 2:
                position = noise.randrange(14, len(data))
                data[position : position + 3] = noise.randbytes(noise.randrange(6))
        yield bytes(data)


@pytest.mark.parametrize("column", COLUMNS)
def test_corrupt_column_files_are_reported_alike(start, tmp_path, base_directory, column):
    """One process of each reads every damaged file, as scans read the files each time."""
    results = []
    for kind in ENGINES:
        data_dir = tmp_path / kind
        shutil.copytree(base_directory, data_dir)
        path = data_dir / FIRST_PART / f"{column}.col"
        engine = start(kind, data_dir)
        replies = []
        for contents in corrupt_columns(path.read_bytes()):
            path.write_bytes(contents)
            replies.append(normalized(engine.run(scan()), data_dir))
        results.append(replies)

    assert results[1] == results[0]
