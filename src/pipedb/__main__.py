import argparse
import logging
import sys
from collections.abc import Sequence
from pathlib import Path
from tempfile import TemporaryDirectory

import pipedb
from pipedb.errors import PipeDBError
from pipedb.pg.server import DEFAULT_PORT, Server


def main(argv: Sequence[str] | None = None) -> None:
    """Run the command line."""
    parser = argparse.ArgumentParser(prog="python -m pipedb")
    commands = parser.add_subparsers(dest="command", required=True)
    serve_parser = commands.add_parser("serve", help="serve a Database to Postgres clients")
    serve_parser.add_argument("data_dir", metavar="DATA_DIR", type=Path)
    serve_parser.add_argument(
        "--port", type=_port, default=DEFAULT_PORT, help="default: %(default)s; 0 picks a free port"
    )
    serve_parser.add_argument(
        "--log-queries", action="store_true", help="log the SQL that clients send to stderr"
    )
    commands.add_parser("demo", help="run a short demo in a temporary directory")
    args = parser.parse_args(argv)
    if args.command == "demo":
        demo()
    else:
        if args.log_queries:
            logging.basicConfig(format="%(asctime)s %(message)s")
            logging.getLogger("pipedb.pg").setLevel(logging.DEBUG)
        serve(args.data_dir, args.port)


def _port(text: str) -> int:
    port = int(text)
    if not 0 <= port <= 65535:
        raise argparse.ArgumentTypeError(f"{port} is not between 0 and 65535")
    return port


def serve(data_dir: Path, port: int) -> None:
    """Serve the Database in ``data_dir`` until interrupted."""
    try:
        with pipedb.open(data_dir) as db, Server(db, port) as server:
            server.stop_on_sigint()
            host, port = server.server_address
            print(f"Serving {data_dir} on {host}:{port} (Ctrl-C stops)", flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    except (PipeDBError, OSError) as error:
        sys.exit(f"Cannot serve {data_dir} on port {port}: {error}")


def demo() -> None:
    """Run a short demo and print the resulting System Tables."""
    with TemporaryDirectory() as directory:
        root = Path(directory)
        data_dir = root / "data"
        csv_path = root / "events.csv"
        csv_path.write_text(
            "ts,user,score\n4,ada,4.5\n5,bob,3.0\n6,cam,1.5\n7,ada,2.0\n8,bob,5.0\n",
            encoding="utf-8",
        )

        with pipedb.open(data_dir) as db:
            create_id = db.create_table(
                "events", [("ts", "int"), ("user", "str"), ("score", "float")], ["ts"]
            )
            statement_id = db.insert_from_statement(
                "events",
                ["ts", "user", "score"],
                [(3, "ada", 2.5), (1, "bob", 1.0), (2, "cam", 3.5)],
            )
            csv_ids = db.insert_from_file("events", csv_path, chunk_size=2)

        print(f"Create Table op_id: {create_id}")
        print(f"Statement insert op_id: {statement_id}")
        print(f"CSV insert op_ids: {csv_ids}")
        for filename in ("catalog.jsonl", "log.jsonl", "parts.jsonl", "recovery.json"):
            print(f"== {filename} ==")
            contents = (data_dir / "_system" / filename).read_text(encoding="utf-8")
            print(contents.rstrip("\n"))


if __name__ == "__main__":
    main()
