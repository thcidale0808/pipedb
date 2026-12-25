#!/usr/bin/env bash
# Run psql 18 (from the postgres:18 Docker image) against the Server, and fail if what it
# prints differs from rust/tests/fixtures/psql.txt. Needs Docker Desktop (or Docker Engine on
# Linux) and a built target/release/pipedb. Usage: rust/tests/psql_check.sh
# After an intended change, save the new output with
# PSQL_OUTPUT=rust/tests/fixtures/psql.txt rust/tests/psql_check.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
pipedb=${PIPEDB_BINARY:-$root/target/release/pipedb}
work=$(mktemp -d)
pid=
trap 'kill "$pid" 2>/dev/null || true; rm -rf "$work"' EXIT

port=15432
"$pipedb" serve "$work/data" --port "$port" >"$work/serve.out" 2>"$work/serve.err" &
pid=$!
disown
for attempt in {1..100}; do
    nc -z 127.0.0.1 "$port" >/dev/null 2>&1 && break
    if [[ $attempt == 100 ]]; then
        cat "$work/serve.err" >&2
        echo "no Server is listening on port $port" >&2
        exit 1
    fi
    sleep 0.1
done

# How a container reaches the Servers, which listen only on this machine's 127.0.0.1.
if [[ $(uname) == Linux ]]; then
    network=(--network host) host=127.0.0.1
else # Docker Desktop
    network=(--add-host host.docker.internal:host-gateway) host=host.docker.internal
fi

run_psql() { # command
    docker run --rm "${network[@]}" postgres:18 \
        psql -h "$host" -p "$port" -U pipedb -X -q -c "$1" 2>&1
}
# Fail here, not in the comparison, if Docker or the Server does not work.
docker pull -q postgres:18 >/dev/null
for statement in 'SELECT version()' \
    'CREATE TABLE events (ts BIGINT, "user" TEXT, score DOUBLE PRECISION) ORDER BY (ts)' \
    "INSERT INTO events (ts, \"user\", score) VALUES (1, 'ada', 1.5), (2, 'bob', 2)"; do
    if ! answer=$(run_psql "$statement"); then
        echo "$answer" >&2
        echo "psql could not run: $statement" >&2
        exit 1
    fi
done

# Every psql meta-command that reads the catalog, and a few plain queries.
commands=(
    '\l' '\dn' '\dt' '\d' '\d events' '\d ev*' '\d+ events' '\dt public.*' '\du' '\dT' '\df'
    'SELECT * FROM events' 'SELECT count(*) FROM events' 'SELECT version()'
    '\d [bad'
)
for command in "${commands[@]}"; do
    echo "== $command"
    # psql exits with 1 when a command fails, which some here do. Anything else is a
    # Docker or connection failure.
    run_psql "$command" || [[ $? == 1 ]]
done | sed 's/ is not valid:.*/ is not valid/' >"$work/psql.txt" # the reason's wording may change

cp "$work/psql.txt" "${PSQL_OUTPUT:-/dev/null}"
diff -u "$root/tests/fixtures/psql.txt" "$work/psql.txt" && echo "psql prints what is recorded"
