#!/usr/bin/env bash
# Run the psql commands of the README's walkthrough, in order, on a new data directory, and
# fail if one prints something other than what the README shows below it. Uses psql 18 from the
# postgres:18 Docker image, so it needs Docker Desktop (or Docker Engine on Linux), and a built
# target/release/pipedb. Usage: rust/tests/walkthrough_check.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
pipedb=${PIPEDB_BINARY:-$root/target/release/pipedb}
work=$(mktemp -d)
pid=
trap 'kill "$pid" 2>/dev/null || true; rm -rf "$work"' EXIT

port=15434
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

# How a container reaches the Server, which listens only on this machine's 127.0.0.1.
if [[ $(uname) == Linux ]]; then
    network=(--network host) host=127.0.0.1
else # Docker Desktop
    network=(--add-host host.docker.internal:host-gateway) host=host.docker.internal
fi
docker pull -q postgres:18 >/dev/null

# Stands in for the psql of the README, whose commands all start with "-h 127.0.0.1".
# The README connects as ada.
psql() {
    shift 2
    docker run --rm -i "${network[@]}" postgres:18 psql -h "$host" -p "$port" -U ada -X "$@"
}

# Put the walkthrough's Nth bash block that runs psql in N.sh, and the text block that follows
# it, if any, in N.expected.
awk -v work="$work" '
    /^## / { walkthrough = ($0 == "## Walkthrough") }
    !walkthrough { next }
    /^```/ {
        if (inside) {
            if (inside == "bash" && block ~ /^psql /) { n++; printf "%s", block > (work "/" n ".sh"); open = n }
            else if (inside == "bash") open = 0
            else if (inside == "text" && open) { printf "%s", block > (work "/" open ".expected"); open = 0 }
            inside = ""
        } else {
            inside = substr($0, 4); block = ""
        }
        next
    }
    inside { block = block $0 "\n" }
' "$root/../README.md"

# Times differ from run to run, and the width of the plan's header with them.
normalise() {
    sed -E -e 's/[[:space:]]+$//' -e '/^$/d' \
        -e 's/time=[0-9.]+ ms/time=N ms/g' -e 's/(Planning|Execution) Time: [0-9.]+ ms/\1 Time: N ms/' \
        -e 's/^ +QUERY PLAN$/QUERY PLAN/' -e 's/^-{20,}$/---/'
}

blocks=0 compared=0
while [[ -f $work/$((blocks + 1)).sh ]]; do
    blocks=$((blocks + 1))
    commands=$(cat "$work/$blocks.sh")
    if ! (eval "set -e; $commands") </dev/null >"$work/$blocks.out" 2>&1; then
        cat "$work/$blocks.out" >&2
        echo "failed: $commands" >&2
        exit 1
    fi
    if [[ -f $work/$blocks.expected ]]; then
        if ! diff -u <(normalise <"$work/$blocks.expected") <(normalise <"$work/$blocks.out"); then
            echo "the README shows something else for: $commands" >&2
            exit 1
        fi
        compared=$((compared + 1))
    fi
done
# So that a change to the README's layout cannot leave nothing to compare.
if ((compared < 7)); then
    echo "only $compared outputs found in the README's walkthrough" >&2
    exit 1
fi
echo "the walkthrough prints what the README shows ($blocks blocks, $compared compared)"
