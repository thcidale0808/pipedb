#!/usr/bin/env bash
# Run psql 18 (from the postgres:18 Docker image) against the Python and the Rust Server,
# and fail if what it prints differs. Needs Docker Desktop, a built rust/target/release/pipedb and
# the pipedb package installed. Usage: tests/parity/psql_check.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
rust=${PIPEDB_RUST_BINARY:-$root/rust/target/release/pipedb}
work=$(mktemp -d)
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true; rm -rf "$work"' EXIT

python - "$work/python" <<'PY'
import sys

import pipedb

with pipedb.open(sys.argv[1]) as db:
    db.create_table("events", [("ts", "int"), ("user", "str"), ("score", "float")], ["ts"])
    db.insert_from_statement("events", ["ts", "user", "score"], [(1, "ada", 1.5), (2, "bob", 2)])
PY
cp -R "$work/python" "$work/rust"

serve() { # name port command...
    local name=$1 port=$2
    shift 2
    "$@" serve "$work/$name" --port "$port" >"$work/$name.out" 2>"$work/$name.err" &
    pids+=($!)
    disown
}
serve python 15432 python -m pipedb
serve rust 15433 "$rust"
for port in 15432 15433; do
    until nc -z 127.0.0.1 "$port" >/dev/null 2>&1; do sleep 0.1; done
done

# Every psql meta-command that reads the catalog, and a few plain queries.
commands=(
    '\l' '\dn' '\dt' '\d' '\d events' '\d ev*' '\d+ events' '\dt public.*' '\du' '\dT' '\df'
    'SELECT * FROM events' 'SELECT count(*) FROM events' 'SELECT version()'
    '\d [bad'
)
for name in python rust; do
    port=$([ "$name" = python ] && echo 15432 || echo 15433)
    for command in "${commands[@]}"; do
        echo "== $command"
        # host.docker.internal is the machine running the Servers (Docker Desktop).
        docker run --rm --add-host host.docker.internal:host-gateway postgres:18 \
            psql -h host.docker.internal -p "$port" -U pipedb \
            -X -q -c "$command" 2>&1 || true
    done | sed 's/ is not valid:.*/ is not valid/' >"$work/$name.psql"  # wording may differ
done

cp "$work/python.psql" "${PSQL_OUTPUT:-/dev/null}"
diff -u "$work/python.psql" "$work/rust.psql" && echo "psql prints the same from both Servers"
