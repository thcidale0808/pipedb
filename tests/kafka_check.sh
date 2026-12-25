#!/usr/bin/env bash
# Start a Kafka broker in Docker, and run the Stream tests against it. Needs Docker and port
# 19092, or the one in KAFKA_PORT. Usage: tests/kafka_check.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
image=apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40
port=${KAFKA_PORT:-19092}
name=pipedb-kafka-$$

docker pull -q "$image" >/dev/null
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT
# The broker's data is thrown away, so it is kept in memory.
docker run -d --name "$name" -p "127.0.0.1:$port:$port" \
    --tmpfs /tmp/kafka-logs --tmpfs /opt/kafka/logs:mode=1777 \
    -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=PLAINTEXT://:$port,CONTROLLER://:29093" \
    -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$port" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_NUM_PARTITIONS=3 \
    "$image" >/dev/null

for attempt in {1..60}; do
    docker exec "$name" /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server "127.0.0.1:$port" >/dev/null 2>&1 && break
    if [[ $attempt == 60 ]]; then
        docker logs "$name" >&2
        echo "the Kafka broker did not start" >&2
        exit 1
    fi
    sleep 1
done

cd "$root"
PIPEDB_KAFKA_BROKERS=127.0.0.1:$port cargo test --locked --test kafka_streams -- --ignored
