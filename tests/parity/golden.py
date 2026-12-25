"""Record what Python pipedb does, as fixtures for the Rust tests to replay without Python.

After a change in behaviour, write them again with ``python -m tests.parity.golden``.
"""

import json
import random
import re
import shlex
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
from itertools import groupby
from pathlib import Path

import pytest

import pipedb
from pipedb.pg.messages import Bind, Describe, Execute, Flush, Parse, Query, Sync, Terminate

from .. import test_readme as readme
from ..psql_queries import COMMANDS
from . import test_compat as compat
from . import test_server as protocol
from . import test_sql as sql
from . import test_storage as storage

FIXTURES = Path(__file__).parents[2] / "rust" / "tests" / "fixtures"


def build_sql(root):
    requests = [
        {"sql": statement, "params": params, "describe": describe}
        for statement, params in sql.corpus()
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


def build_serve(root):
    """Why ``serve`` cannot start, and what it prints when it does."""
    data_dir = root / "data"

    def refused(case, port):
        command = [sys.executable, "-m", "pipedb", "serve", str(data_dir), "--port", str(port)]
        result = subprocess.run(command, capture_output=True, text=True, check=False, timeout=60)
        message = result.stderr.replace(str(data_dir), "<data>").replace(str(port), "<port>")
        message = re.sub(r"Errno \d+", "Errno <n>", message)
        return {"case": case, "status": result.returncode, "stderr": message}

    with socket.create_server(("127.0.0.1", 0)) as taken:
        in_use = refused("port in use", taken.getsockname()[1])
    with protocol.ServerProcess("python", data_dir) as server:
        banner = server.banner.replace(str(data_dir), "<data>")
        banner = re.sub(r":\d+ ", ":<port> ", banner)
        locked = refused("locked directory", 0)
    return [{"case": "banner", "stdout": banner}, in_use, locked]


# --- Storage ----------------------------------------------------------------


def latin1(data):
    """Bytes as a string with one character for each, which JSON can hold and a diff can show."""
    return data.decode("latin-1")


class Area:
    """A directory for one storage case. Its path is written as ``<TMP>``."""

    def __init__(self, root, name):
        self.root = root / name
        self.root.mkdir(parents=True)

    def mask(self, text):
        return text.replace(str(self.root), "<TMP>")

    def masked(self, value):
        return json.loads(self.mask(json.dumps(value)))

    def image(self, name="db"):
        """Every file and directory of a data directory: null, text or hex."""
        data_dir = self.root / name
        image = {}
        for path in sorted(data_dir.rglob("*")):
            key = path.relative_to(data_dir).as_posix()
            if path.is_dir():
                image[key] = None
                continue
            data = path.read_bytes()
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                text = None
            if text is None or path.suffix == ".col":
                image[key] = {"hex": data.hex()}
            else:
                image[key] = self.mask(text)
        self.mask_offsets(data_dir, image)
        return image

    def mask_offsets(self, data_dir, image):
        """Count the Operation Log offsets of ``recovery.json`` in the masked log.

        The log holds the paths of CSV files, so its offsets depend on how long ``<TMP>`` is.
        """
        recovery, log = "_system/recovery.json", "_system/log.jsonl"
        if isinstance(image.get(recovery), str) and (data_dir / log).is_file():
            data = (data_dir / log).read_bytes()
            root = str(self.root).encode()

            def masked(match):
                before = data[: int(match[2])].replace(root, b"<TMP>")
                return f"{match[1]}{len(before)}"

            image[recovery] = re.sub(r'("log": ?)(\d+)', masked, image[recovery])

    def run(self, commands, name="db"):
        """Open the data directory, run the commands and close; return every reply."""
        engine = storage.PythonEngine(self.root / name)
        replies = [engine.opened]
        if "ok" in engine.opened:
            replies += [engine.run(command) for command in commands]
        engine.close()
        return self.masked(replies)


def segments(*parts):
    """A file as ``[text, repeats]`` pairs, one character of text for each byte."""
    return [[latin1(data), times] for data, times in parts]


def contents(pairs):
    return b"".join(text.encode("latin-1") * times for text, times in pairs)


def write_csv(area, name, pairs):
    path = area.root / name
    path.write_bytes(contents(pairs))
    return path


def workload(area):
    csv = write_csv(area, "events.csv", segments((storage.CSV.encode(), 1)))
    columns = ["ts", "user", "score", "ok"]
    commands = [
        storage.EVENTS,
        storage.create("empty", [["id", "int"]], ["id"]),
        storage.insert(
            "events",
            ["user", "ok", "score", "ts"],
            [["zed", True, 3, 2], ["", False, 1e-7, 2], ["zed", False, -0.0, 1]],
        ),
        storage.insert_csv(csv, chunk_size=2),
        storage.insert("events", columns, [[-5, "bob", 1.7976931348623157e308, False]]),
        storage.scan(),
        storage.scan(columns=["score", "ok"]),
        storage.scan("empty"),
    ]
    replies = area.run(commands)
    return {
        "files": {"events.csv": segments((storage.CSV.encode(), 1))},
        "commands": area.masked(commands),
        "replies": replies,
        "image": area.image(),
    }


def build_invalid_statements(root):
    """The commands of ``storage.test_invalid_statements_fail_alike``."""
    area = Area(root, "invalid")
    captured = []

    def compare(_start, _tmp_path, commands, setup=(storage.EVENTS,)):
        captured.extend([*setup, *commands])

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(storage, "compare", compare)
        storage.test_invalid_statements_fail_alike(None, None)
    replies = area.run(captured)
    return {"files": {}, "commands": captured, "replies": replies, "image": area.image()}


# --- Crashes ----------------------------------------------------------------


def build_crashes(root):
    cases = []
    header = b"ts,user,score,ok\n1,a,1,true\n2,b,2,false\n3,c,3,true\n"
    columns = storage.COLUMNS
    for operation, step, nth in storage.CRASHES:
        area = Area(root, f"crash-{operation}-{step}")
        csv = write_csv(area, "events.csv", segments((header, 1)))
        row = [[4, "d", 4, True]]
        insert = storage.insert("events", columns, row)
        setup = [] if operation == "create" else [storage.EVENTS, insert]
        command = {
            "create": storage.EVENTS,
            "insert": insert,
            "csv": storage.insert_csv(csv, chunk_size=1),
        }[operation]
        retry = [command if operation == "create" else insert, storage.scan()]

        engine = storage.PythonEngine(area.root / "db")
        for step_command in setup:
            assert "ok" in engine.run(step_command)
        with pytest.MonkeyPatch.context() as patch:
            engine.crash(command, step, nth, patch)
        crashed = area.image()
        area.run([])
        recovered = area.image()
        replies = area.run(retry)
        cases.append(
            {
                "name": f"{operation} at {step} {nth}",
                "files": {"events.csv": segments((header, 1))},
                "setup": area.masked(setup),
                "command": area.masked(command),
                "step": step,
                "nth": nth,
                "crashed": crashed,
                "recovered": recovered,
                "retry": area.masked(retry),
                "replies": replies,
                "after": area.image(),
            }
        )
    return cases


# --- Damage -----------------------------------------------------------------


def build_paths(root):
    area = Area(root, "paths")
    (area.root / "file").write_text("")
    (area.root / "blocked").mkdir()
    (area.root / "blocked" / "_system").write_text("")
    return [
        {"path": name, "replies": area.run([], name)} for name in ["file", "file/below", "blocked"]
    ]


def diff(base, changed):
    """What turns ``base`` into ``changed``; a removed path is false."""
    changes = {key: value for key, value in changed.items() if base.get(key, False) != value}
    return changes | {key: False for key in base if key not in changed}


def build_corruptions(root):
    base = Area(root, "corrupt-base")
    columns = storage.COLUMNS
    rows = [[1, "a", 1.0, True], [2, "b", 2.0, False]]
    base.run(
        [
            storage.create("events", storage.EVENTS["columns"], ["user", "ts"]),
            storage.insert("events", columns, rows),
            storage.insert("events", columns, [[3, "a", 1.5, True]]),
        ]
    )
    base_image = base.image()
    commands = [
        storage.scan(),
        storage.insert("events", columns, [[9, "z", 9, True]]),
        storage.create("other", [["a", "int"]], ["a"]),
        storage.scan(),
    ]
    cases = []
    for index, (name, corrupt) in enumerate(storage.CORRUPTIONS.items()):
        area = Area(root, f"corrupt-{index}")
        shutil.copytree(base.root / "db", area.root / "db")
        corrupt(area.root / "db")
        changes = diff(base_image, area.image())
        cases.append({"name": name, "changes": changes, "replies": area.run(commands)})

    column_cases = {}
    for column in columns:
        area = Area(root, f"column-{column}")
        shutil.copytree(base.root / "db", area.root / "db")
        path = area.root / "db" / storage.FIRST_PART / f"{column}.col"
        engine = storage.PythonEngine(area.root / "db")
        # The listed damage, and the first of the random ones.
        damaged = list(storage.corrupt_columns(path.read_bytes()))[:78]
        replies = []
        for data in damaged:
            path.write_bytes(data)
            replies.append({"data": data.hex(), "reply": area.masked(engine.run(storage.scan()))})
        engine.close()
        column_cases[column] = replies

    return {
        "base": base_image,
        "commands": commands,
        "cases": cases,
        "column_path": storage.FIRST_PART.as_posix(),
        "columns": column_cases,
    }


# --- CSV --------------------------------------------------------------------


def build_csv_fields(root):
    cases = {}
    for column_type in ["int", "float", "str", "bool"]:
        area = Area(root, f"fields-{column_type}")
        files, commands = {}, [storage.create("t", [["v", column_type], ["k", "int"]], ["k"])]
        for index, field in enumerate(storage.FIELDS):
            quoted = field.replace('"', '""')
            files[f"{index}.csv"] = segments((f'v,k\n"{quoted}",1\n'.encode(), 1))
            path = write_csv(area, f"{index}.csv", files[f"{index}.csv"])
            commands.append(storage.insert_csv(path, table="t"))
        commands.append(storage.scan("t"))
        cases[column_type] = {
            "files": files,
            "commands": area.masked(commands),
            "replies": area.run(commands),
        }
    return cases


def csv_segments():
    """``storage.csv_files``, with its long runs written once."""
    header = b"ts,user,score,ok\n"
    row = b"1,a,1,true\n"
    rows = header + row * 2000
    for data in storage.csv_files():
        if len(data) == len(rows) + 1:
            offset = data.index(b"\xff")
            whole, part = divmod(offset - len(header), len(row))
            yield segments(
                (header, 1),
                (row, whole),
                (row[:part] + b"\xff" + row[part:], 1),
                (row, 2000 - whole - 1),
            )
        elif run := re.search(rb"x{1000,}|a{1000,}|(?:\xc3\xa9){1000,}", data):
            unit = run.group()[: 2 if run.group()[0] == 0xC3 else 1]
            times = len(run.group()) // len(unit)
            yield segments((data[: run.start()], 1), (unit, times), (data[run.end() :], 1))
        else:
            yield segments((data, 1))


def row_runs(rows):
    """Runs of equal rows as ``[row, count]``, with each long string as ``[character, count]``."""

    def short(value):
        if isinstance(value, str) and len(value) > 100:
            return [[character, len(list(run))] for character, run in groupby(value)]
        return value

    return [[[short(value) for value in row], len(list(run))] for row, run in groupby(rows)]


def build_csv_failures(root):
    files = {}
    for index, (pairs, data) in enumerate(zip(csv_segments(), storage.csv_files(), strict=True)):
        assert contents(pairs) == data
        files[f"{index}.csv"] = pairs
    cases = {}
    for chunk_size in [1, 3, 700]:
        area = Area(root, f"failures-{chunk_size}")
        commands = [storage.EVENTS]
        for name, pairs in files.items():
            path = write_csv(area, name, pairs)
            size = chunk_size if path.stat().st_size < 1000 else max(chunk_size, 300)
            commands.append(storage.insert_csv(path, chunk_size=size))
        commands += [
            storage.insert_csv(area.root / "missing.csv"),
            storage.insert_csv(area.root),
            storage.insert_csv(area.root / "0.csv", chunk_size=0),
            storage.insert_csv(area.root / "0.csv", chunk_size=-1),
            storage.insert_csv(area.root / "0.csv", table="missing"),
        ]
        replies = area.run([*commands, storage.scan()])
        cases[str(chunk_size)] = {
            "commands": area.masked(commands),
            "replies": replies[:-1],
            "rows": row_runs(replies[-1]["ok"]),
        }
    return {"files": files, "cases": cases}


def build_csv_random(root):
    area = Area(root, "random")
    random_text = random.Random(1)
    files, commands = {}, [storage.create("t", [["v", "str"], ["w", "str"]], ["v", "w"])]
    for index in range(300):
        body = "".join(random_text.choices('a1,"\r\n ', k=random_text.randrange(1, 25)))
        files[f"{index}.csv"] = segments((f"v,w\n{body}".encode(), 1))
        path = write_csv(area, f"{index}.csv", files[f"{index}.csv"])
        commands.append(storage.insert_csv(path, chunk_size=2, table="t"))
    commands.append(storage.scan("t"))
    return {"files": files, "commands": area.masked(commands), "replies": area.run(commands)}


# --- The wire protocol ------------------------------------------------------


def without_regex_reason(frame):
    """Leave out what the regex library said about a bad ``\\d`` pattern, which is its own."""
    body = re.sub(rb" is not valid: [^\0]*", b" is not valid", frame[5:])
    return frame[:1] + (len(body) + 4).to_bytes(4, "big") + body


class Frames(list):
    """The replies of one client, also written to the log of the whole exchange."""

    def __init__(self, events, number):
        super().__init__()
        self.events = events
        self.number = number

    def append(self, frame):
        super().append(frame)
        self.events.append(["closed", self.number] if frame == b"closed" else [None, self, frame])


class Tap:
    """A socket that logs what is sent."""

    def __init__(self, socket, events, number):
        self.socket = socket
        self.events = events
        self.number = number

    def sendall(self, data):
        self.events.append(["send", self.number, latin1(data)])
        self.socket.sendall(data)

    def close(self):
        self.events.append(["close", self.number])
        self.socket.close()

    def __getattr__(self, name):
        return getattr(self.socket, name)


def record(data_dir, exchange, *flags, finish=None):
    """Return everything the clients of ``exchange`` send and receive, in order.

    ``finish`` is called with the Server once the exchange is over.
    """
    events = []
    with protocol.ServerProcess("python", data_dir, *flags) as server:
        with protocol.clients(server.server_address[1]) as connect:
            count = []

            def recorded(start=True, startup=protocol.STARTUP):
                number = len(count)
                count.append(number)
                events.append(["connect", number])
                client = connect(start=False)
                client.socket = Tap(client.socket, events, number)
                client.frames = Frames(events, number)
                if start:
                    client.start(startup)
                return client

            recorded.events = events
            exchange(recorded, data_dir)
            if finish:
                finish(server, recorded)
    for event in events:
        if event[0] is None:
            _, frames, frame = event
            frame = protocol.masked(frame, data_dir) if len(frame) > 1 else frame
            if frame[:1] == b"E":
                frame = without_regex_reason(frame)
            event[:] = ["receive", frames.number, latin1(frame)]
    return events


def corrupt_data(connect, data_dir):
    client = connect()
    client.query(protocol.CREATE)
    client.query(protocol.INSERT)
    for path in data_dir.rglob("b.col"):
        path.write_bytes(b"")
        connect.events.append(["truncate", path.relative_to(data_dir).as_posix()])
    client.query("SELECT b FROM t")
    client.run("SELECT b FROM t")
    client.query("COMMIT")


def beyond_engine(connect, _):
    client = connect()
    statement = "SELECT 'a'::regclass FROM pg_catalog.pg_index"
    client.query(statement)
    client.run(statement)
    client.send(Parse("", statement), Flush())
    client.receive()
    client.batch()
    client.send(Query(statement), Sync(), Terminate())
    client.drain()


EXCHANGES = {
    "startup": protocol.startup,
    "simple_queries": protocol.simple_queries,
    "errors": protocol.errors,
    "extended_protocol": protocol.extended_protocol,
    "beyond_engine": beyond_engine,
    "malformed_messages": protocol.malformed_messages,
    "huge_float_parameters": protocol.huge_float_parameters,
    "corrupt_data": corrupt_data,
}


def build_protocol(root):
    return {name: record(root / name, exchange) for name, exchange in EXCHANGES.items()}


def build_log(root):
    """What ``--log-queries`` writes, and the exchange that makes it write that."""
    logged = []

    def exchange(connect, _):
        client = connect()
        client.query(protocol.CREATE)
        client.run("SELECT a FROM t")
        client.send(Terminate())
        client.drain()
        connect().socket.close()

    def finish(server, connect):
        while "disconnected" not in server.errors():
            pass
        connect.events.append(["await", "disconnected"])
        connect().query("COMMIT")  # still connected when the server stops
        connect.events.append(["interrupt"])
        server.interrupt()
        text = re.sub(r"(?m)^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} ", "<time> ", server.errors())
        logged.extend(re.sub(r"\('127\.0\.0\.1', \d+\)", "<client>", text).splitlines())

    events = record(root / "log", exchange, "--log-queries", finish=finish)
    return {"events": events, "lines": logged}


def build_walkthrough(root):
    """The Database the README's walkthrough leaves, and what its ``psql`` commands then get."""
    area = Area(root, "walkthrough")
    blocks = readme.blocks(readme.section("Walkthrough"))
    for language, code in blocks:
        if language == "python":
            command = [sys.executable, "-c", code]
            subprocess.run(command, cwd=area.root, capture_output=True, check=True, timeout=60)
    image = area.image("data")
    commands = [shlex.split(code)[-1] for _, code in blocks if code.startswith("psql ")]
    assert len(commands) == 4

    def exchange(connect, _):
        client = connect()
        for command in commands:
            client.query(COMMANDS.get(command, command))
        client.send(Terminate())
        client.drain()

    return {"image": image, "events": record(area.root / "data", exchange)}


# --- Parameters -------------------------------------------------------------


def integer_parameters(connect, _):
    client = connect()
    client.query(protocol.CREATE)
    client.query(protocol.INSERT)
    protocol.bind_each(client, protocol.INTEGER_PARAMETERS)


def build_protocol_integers(root):
    return {"integer parameters": record(root, integer_parameters)}


# float8, float4, bool, text and name.
PLAIN_PARAMETERS = (701, 700, 16, 25, 19)


def plain_parameters(connect, _):
    client = connect()
    client.query(protocol.CREATE)
    client.query(protocol.INSERT)
    columns = {oid: protocol.OTHER_PARAMETERS[oid] for oid in PLAIN_PARAMETERS}
    protocol.bind_each(client, columns)
    # Binary values that match a row, which a wrong byte order or width would miss.
    matching = [(701, "c", struct.pack("!d", 0.5)), (700, "c", struct.pack("!f", 0.5))]
    for oid, column, data in [*matching, (16, "d", b"\1")]:
        sql = f"SELECT a FROM t WHERE {column} = $1"
        client.batch(Parse("", sql, (oid,)), Bind("", "", (data,), (1,)), Execute())


def build_protocol_plain(root):
    return {"float, boolean and text parameters": record(root, plain_parameters)}


# varchar, and a type left to the server, for text and float columns.
REMAINING_PARAMETERS = (1043, 0, 705)


def remaining_parameters(connect, _):
    client = connect()
    client.query(protocol.CREATE)
    client.query(protocol.INSERT)
    columns = {oid: protocol.OTHER_PARAMETERS[oid] for oid in REMAINING_PARAMETERS}
    protocol.bind_each(client, columns)
    # Binary values of an untyped parameter that match a row, read as the column's type.
    for oid, column, data in [(0, "a", struct.pack("!q", 1)), (705, "c", struct.pack("!d", 0.5))]:
        sql = f"SELECT a FROM t WHERE {column} = $1"
        client.batch(Parse("", sql, (oid,)), Bind("", "", (data,), (1,)), Execute())
    protocol.refused_parameters(client)


def build_protocol_remaining(root):
    return {"remaining and refused parameters": record(root, remaining_parameters)}


# --- Many values ------------------------------------------------------------


def values(connect, _):
    """``protocol.values`` with fewer random floats."""
    client = connect()
    client.query(protocol.CREATE)
    generator = random.Random(0)
    floats = [struct.unpack("!d", generator.randbytes(8))[0] for _ in range(150)]
    floats += [0.0, -0.0, 1e15, 1e16, 1e-4, 1e-5, 2.0**-25, 5e-324, 1000000000000000.25]
    floats = [value for value in floats if value == value and abs(value) != float("inf")]
    params, rows = [], []
    for number, value in enumerate(floats):
        rows.append(f"(${4 * number + 1}, ${4 * number + 2}, ${4 * number + 3}, ${4 * number + 4})")
        params += [struct.pack("!q", number), "é\t'\\".encode(), struct.pack("!d", value), b"\1"]
    insert = f"INSERT INTO t (a, b, c, d) VALUES {', '.join(rows)}"
    client.batch(Parse("", insert), Bind("", "", tuple(params), (1,)), Execute())
    client.query(protocol.TABLE)
    bind = Bind("", "", result_formats=(1,))
    client.batch(Parse("", protocol.TABLE), bind, Describe("P"), Execute())
    bind = Bind("", "", result_formats=(1, 0, 1, 0))
    client.batch(Parse("", protocol.TABLE), bind, Describe("P"), Execute("", 3))


def build_protocol_values(root):
    return {"values": record(root, values)}


def build_protocol_catalog_values(root):
    return {"catalog_values": record(root, protocol.catalog_values)}


# --- Catalog queries --------------------------------------------------------


COMPAT_SETUP = [
    "CREATE TABLE events (ts BIGINT, score DOUBLE PRECISION) ORDER BY (ts)",
    "CREATE TABLE users (email TEXT) ORDER BY (email)",
    'CREATE TABLE "Events" (ts BIGINT) ORDER BY (ts)',
    "INSERT INTO events (ts, score) VALUES (0, 0.0), (1, 0.5), (2, 1.0), (3, 1.5), (4, 2.0)",
    "INSERT INTO users (email) VALUES ('u.x'), ('  x')",
]


def catalog_queries(first, end):
    """The exchange of some of the queries that psql and DBeaver send."""

    def exchange(connect, _):
        client = connect(startup=compat.STARTUP)
        for statement in COMPAT_SETUP:
            client.query(statement)
        for query, params in list(compat.compat_cases.queries())[first:end]:
            for request in compat.requests(query, params):
                client.send(*request)
                client.until_ready()

    return exchange


def build_protocol_catalog_1(root):
    return {"catalog_queries": record(root, catalog_queries(0, 22))}


def build_protocol_catalog_5(root):
    return {"catalog_queries": record(root, catalog_queries(106, 124))}


def build_protocol_catalog_2(root):
    return {"catalog_queries": record(root, catalog_queries(22, 47))}


def build_protocol_catalog_3(root):
    return {"catalog_queries": record(root, catalog_queries(47, 69))}


def build_protocol_catalog_4(root):
    return {"catalog_queries": record(root, catalog_queries(69, 106))}


BUILDERS = {
    "sql": build_sql,
    "demo": build_demo,
    "serve": build_serve,
    "storage_workload": lambda root: workload(Area(root, "workload")),
    "storage_invalid": build_invalid_statements,
    "storage_crashes": build_crashes,
    "storage_corruption": build_corruptions,
    "storage_paths": build_paths,
    "csv_fields": build_csv_fields,
    "csv_failures": build_csv_failures,
    "csv_random": build_csv_random,
    "protocol": build_protocol,
    "query_log": build_log,
    "walkthrough": build_walkthrough,
    "protocol_integers": build_protocol_integers,
    "protocol_plain": build_protocol_plain,
    "protocol_remaining": build_protocol_remaining,
    "protocol_values": build_protocol_values,
    "protocol_catalog_values": build_protocol_catalog_values,
    "protocol_catalog_1": build_protocol_catalog_1,
    "protocol_catalog_5": build_protocol_catalog_5,
    "protocol_catalog_2": build_protocol_catalog_2,
    "protocol_catalog_3": build_protocol_catalog_3,
    "protocol_catalog_4": build_protocol_catalog_4,
}


def compact(value):
    return json.dumps(value, separators=(",", ":"))


def dump(value, depth=0):
    """JSON with one line for each entry of the outer two levels, so that a diff stays small."""
    if depth < 2 and isinstance(value, (dict, list)) and value:
        if isinstance(value, dict):
            items = [f"{compact(k)}:{dump(v, depth + 1)}" for k, v in value.items()]
            start, end = "{", "}"
        else:
            items = [dump(v, depth + 1) for v in value]
            start, end = "[", "]"
        return f"{start}\n" + ",\n".join(items) + f"\n{end}"
    return compact(value)


def build(name):
    """The fixture as text, with one entry on each line, so that a diff stays small."""
    with tempfile.TemporaryDirectory() as directory:
        value = BUILDERS[name](Path(directory).resolve())
    if isinstance(value, list):
        return "[\n" + ",\n".join(map(compact, value)) + "\n]\n"
    return dump(value) + "\n"


if __name__ == "__main__":
    FIXTURES.mkdir(exist_ok=True)
    for name in sys.argv[1:] or BUILDERS:
        (FIXTURES / f"{name}.json").write_text(build(name), encoding="utf-8")
        print(name, (FIXTURES / f"{name}.json").stat().st_size)
