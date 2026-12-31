#!/usr/bin/env bash
# Start SeaweedFS, a store that speaks the S3 protocol, and run the S3 tests against it. It listens
# on 127.0.0.1 only and forgets everything at the end; nothing here reaches AWS.
#
# The release is downloaded once into target/s3, or taken from WEED if that names a binary. Set
# S3_PORT if ports 28333 to 28336, or those 10000 above, are taken.
# Usage: tests/s3_check.sh [test name]
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
version=4.59
port=${S3_PORT:-28333}

case "$(uname -s)-$(uname -m)" in
    Darwin-arm64)
        build=darwin_arm64
        sum=a4264d3e8aacc785be75a8e1b6407724c0d9d64dd398f0ba9d02846be3cdde67 ;;
    Darwin-x86_64)
        build=darwin_amd64
        sum=3cfc0e8a0bf0e7e3062cc178827a6ce99d1395780457c3679cd18d447030597a ;;
    Linux-aarch64)
        build=linux_arm64
        sum=671fec214cf7ffcd92be414524790d726f77676e874d12f7d0f58d504456bf08 ;;
    Linux-x86_64)
        build=linux_amd64
        sum=6d4d63ecde9772b34aea4a23d159179dab050ad5d0163d2718d619c88728d8ab ;;
    *)
        echo "no SeaweedFS release is pinned for this machine; set WEED" >&2
        exit 1 ;;
esac

if [[ -z ${WEED:-} ]]; then
    WEED=$root/target/s3/weed-$version-$build
    if [[ ! -x $WEED ]]; then
        mkdir -p "$root/target/s3"
        download=$(mktemp -d "$root/target/s3/download.XXXXXX")
        curl -fsSL --retry 3 -o "$download/weed.tar.gz" \
            "https://github.com/seaweedfs/seaweedfs/releases/download/$version/$build.tar.gz"
        if command -v sha256sum >/dev/null; then
            actual=$(sha256sum "$download/weed.tar.gz")
        else
            actual=$(shasum -a 256 "$download/weed.tar.gz")
        fi
        if [[ ${actual%% *} != "$sum" ]]; then
            echo "the SeaweedFS download has another checksum: ${actual%% *}" >&2
            exit 1
        fi
        tar -xzf "$download/weed.tar.gz" -C "$download" weed
        mv "$download/weed" "$WEED"
        rm -r "$download"
    fi
fi

data=$(mktemp -d)
server=
stop() {
    if [[ -n $server ]]; then
        kill "$server" 2>/dev/null || true
        wait "$server" 2>/dev/null || true
    fi
    rm -rf "$data"
}
trap stop EXIT

# Not real credentials: they only exist in this server.
export AWS_ACCESS_KEY_ID=pipedb-test AWS_SECRET_ACCESS_KEY=pipedb-test-secret
unset AWS_SESSION_TOKEN AWS_PROFILE
cat >"$data/s3.json" <<EOF
{"identities": [{"name": "test", "actions": ["Admin", "Read", "Write", "List"],
  "credentials": [{"accessKey": "$AWS_ACCESS_KEY_ID", "secretKey": "$AWS_SECRET_ACCESS_KEY"}]}]}
EOF
mkdir "$data/store"
# By default it takes no writes on a disk that is more than 99% full. The tests need little.
"$WEED" server -dir="$data/store" -ip=127.0.0.1 -ip.bind=127.0.0.1 -master.telemetry=false \
    -master.port=$((port + 1)) -volume.port=$((port + 2)) -volume.max=20 \
    -volume.minFreeSpace=200MiB \
    -filer -filer.port=$((port + 3)) -s3 -s3.port="$port" -s3.config="$data/s3.json" \
    >"$data/log" 2>&1 &
server=$!

endpoint=http://127.0.0.1:$port
bucket=pipedb-tests
for attempt in {1..60}; do
    created=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --aws-sigv4 aws:amz:us-east-1:s3 \
        -u "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" "$endpoint/$bucket" || true)
    [[ $created == 200 ]] && break
    if [[ $attempt == 60 ]] || ! kill -0 "$server" 2>/dev/null; then
        cat "$data/log" >&2
        echo "SeaweedFS did not start" >&2
        exit 1
    fi
    sleep 0.5
done

cd "$root"
# Each test runs its cases at once, so few tests at a time are enough.
PIPEDB_S3_ENDPOINT=$endpoint PIPEDB_S3_BUCKET=$bucket \
    cargo test --locked --test s3_storage -- --ignored --test-threads=4 "$@"
