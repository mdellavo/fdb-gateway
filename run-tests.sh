#!/usr/bin/env bash
# Run Rust integration tests and Python e2e tests.
#
# Usage:
#   ./run-tests.sh          # both suites
#   ./run-tests.sh rust     # Rust only
#   ./run-tests.sh python   # Python only
#
# Requirements:
#   - Docker running (both suites spin up FDB via docker-compose)
#   - Docker images pre-built: docker-compose build
#   - FDB client library on macOS: /usr/local/lib/libfdb_c.dylib
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")" && pwd)"
SUITE="${1:-all}"

run_rust() {
    echo "==> Starting FDB..."
    docker compose -f "$REPO_ROOT/docker-compose.yml" up fdb --detach

    echo "==> Waiting for FDB to be healthy..."
    for i in $(seq 1 40); do
        status=$(docker inspect --format='{{.State.Health.Status}}' \
            "$(docker compose -f "$REPO_ROOT/docker-compose.yml" ps -q fdb)" 2>/dev/null)
        if [ "$status" = "healthy" ]; then
            echo "  FDB healthy."
            break
        fi
        if [ "$i" -eq 40 ]; then
            echo "FDB did not become healthy in time (last status: $status)." >&2
            exit 1
        fi
        echo "  attempt $i/40 (status: ${status:-starting})..."
        sleep 3
    done

    echo "==> Initializing FDB cluster..."
    docker compose -f "$REPO_ROOT/docker-compose.yml" up fdb-init

    FDB_CLUSTER_FILE="$(docker compose -f "$REPO_ROOT/docker-compose.yml" \
        exec fdb cat /etc/foundationdb/fdb.cluster 2>/dev/null | tr -d '\r')"
    CLUSTER_FILE="$(mktemp /tmp/fdb-XXXXXX.cluster)"
    echo "$FDB_CLUSTER_FILE" > "$CLUSTER_FILE"
    trap 'rm -f "$CLUSTER_FILE"' RETURN

    echo "==> Running Rust integration tests..."
    RUSTFLAGS="-L /usr/local/lib" \
    FDB_CLUSTER_FILE="$CLUSTER_FILE" \
        cargo test --manifest-path "$REPO_ROOT/Cargo.toml" -- --test-threads=1

    echo "==> Stopping FDB..."
    docker compose -f "$REPO_ROOT/docker-compose.yml" down
}

run_python() {
    echo "==> Installing Python test dependencies..."
    pip install -q -e "$REPO_ROOT/python-client[test]"

    echo "==> Running Python e2e tests..."
    pytest "$REPO_ROOT/python-client/tests/" -v
}

case "$SUITE" in
    rust)   run_rust ;;
    python) run_python ;;
    all)    run_rust; run_python ;;
    *)
        echo "Usage: $0 [rust|python|all]" >&2
        exit 1
        ;;
esac

echo ""
echo "All tests passed."
