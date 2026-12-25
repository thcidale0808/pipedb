#!/usr/bin/env bash
# Run psql 18 (from the postgres:18 Docker image) against the Python and the Rust Server,
# and fail if what it prints differs. Needs Docker Desktop (or Docker Engine on Linux), a built rust/target/release/pipedb and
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
    for attempt in {1..100}; do
        nc -z 127.0.0.1 "$port" >/dev/null 2>&1 && break
        if [[ $attempt == 100 ]]; then
            cat "$work"/*.err >&2
            echo "no Server is listening on port $port" >&2
            exit 1
        fi
        sleep 0.1
    done
done

# How a container reaches the Servers, which listen only on this machine's 127.0.0.1.
if [[ $(uname) == Linux ]]; then
    network=(--network host) host=127.0.0.1
else # Docker Desktop
    network=(--add-host host.docker.internal:host-gateway) host=host.docker.internal
fi

run_psql() { # port command
    docker run --rm "${network[@]}" postgres:18 \
        psql -h "$host" -p "$1" -U pipedb -X -q -c "$2" 2>&1
}
# Fail here, not in the comparison, if Docker or a Server does not work: the same error from
# both would compare equal.
docker pull -q postgres:18 >/dev/null
for port in 15432 15433; do
    if ! answer=$(run_psql "$port" 'SELECT version()'); then
        echo "$answer" >&2
        echo "psql could not query the Server on port $port" >&2
        exit 1
    fi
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
        # psql exits with 1 when a command fails, which some here do. Anything else is a
        # Docker or connection failure.
        run_psql "$port" "$command" || [[ $? == 1 ]]
    done | sed 's/ is not valid:.*/ is not valid/' >"$work/$name.psql"  # wording may differ
done

# The recorded output, which the Rust tests keep once the Python version is gone.
cp "$work/python.psql" "${PSQL_OUTPUT:-/dev/null}"
diff -u "$root/rust/tests/fixtures/psql.txt" "$work/python.psql"
diff -u "$work/python.psql" "$work/rust.psql" && echo "psql prints the same from both Servers"
