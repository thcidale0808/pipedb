#!/usr/bin/env bash
# Start a RabbitMQ broker in Docker, and run the Stream tests against it. Needs Docker and port
# 15552, or the one in RABBITMQ_PORT. Usage: tests/rabbitmq_check.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
image=rabbitmq:4.2.9-alpine@sha256:260a1a45e055e8481ca5665bc4468e94b094200f6a58f11e3be0839adf702011
port=${RABBITMQ_PORT:-15552}
name=pipedb-rabbitmq-$$

docker pull -q "$image" >/dev/null
trap 'docker rm -fv "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$name" -p "127.0.0.1:$port:5552" "$image" \
    sh -c 'rabbitmq-plugins enable --offline rabbitmq_stream && exec docker-entrypoint.sh rabbitmq-server' \
    >/dev/null

for attempt in {1..60}; do
    docker exec "$name" rabbitmq-diagnostics -q check_port_listener 5552 >/dev/null 2>&1 && break
    if [[ $attempt == 60 ]]; then
        docker logs "$name" >&2
        echo "the RabbitMQ broker did not start" >&2
        exit 1
    fi
    sleep 1
done

cd "$root"
PIPEDB_RABBITMQ_BROKER=127.0.0.1:$port PIPEDB_RABBITMQ_CONTAINER=$name \
    cargo test --locked --test rabbitmq_streams -- --ignored
