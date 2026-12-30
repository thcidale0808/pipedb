#!/usr/bin/env bash
# Start an SQS-compatible server in Docker, and run the Stream tests against it. Needs Docker and
# port 19324, or the one in SQS_PORT. Never reaches AWS. Usage: tests/sqs_check.sh [TEST_NAME...]
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
image=softwaremill/elasticmq-native:1.7.1@sha256:e4580ab9ad1bd5cd37b4ba04911bc5ccc8cd2d9ab4de56ece65acee71c24e05c
port=${SQS_PORT:-19324}
name=pipedb-sqs-$$
endpoint=http://127.0.0.1:$port

docker pull -q "$image" >/dev/null
trap 'docker rm -fv "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$name" -p "127.0.0.1:$port:9324" "$image" >/dev/null

for attempt in {1..60}; do
    curl -fs -m 2 -o /dev/null "$endpoint/?Action=ListQueues" && break
    if [[ $attempt == 60 ]]; then
        docker logs "$name" >&2
        echo "the SQS server did not start" >&2
        exit 1
    fi
    sleep 1
done

cd "$root"
# Test credentials only: the caller's own, from wherever AWS's tools find them, are out of reach.
for variable in $(compgen -e AWS_ || true); do unset "$variable"; done
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
export AWS_EC2_METADATA_DISABLED=true
export AWS_ACCESS_KEY_ID=PIPEDBTESTKEY AWS_SECRET_ACCESS_KEY=pipedb-test-secret
export AWS_SESSION_TOKEN=pipedb-test-token
export AWS_ENDPOINT_URL_SQS=$endpoint
PIPEDB_SQS_ENDPOINT=$endpoint \
    cargo test --locked --test sqs_streams -- --ignored "$@"
