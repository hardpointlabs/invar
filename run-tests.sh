#!/bin/bash

set -e

PID_FILE="/tmp/kv-test-daemon.pid"
LOG_FILE="/tmp/kv-test-daemon.log"
PORT=6379
# A process serves either Redis or docdb, so docdb gets a daemon of its own.
DOCDB_PID_FILE="/tmp/kv-test-docdb-daemon.pid"
DOCDB_LOG_FILE="/tmp/kv-test-docdb-daemon.log"
DOCDB_PORT=27017
# Listener and backend are independent choices; docdb runs on Fjall here.
DOCDB_DATA_DIR=$(mktemp -d /tmp/kv-test-docdb-data.XXXXXX)
MAX_WAIT=10

stop_daemon() {
    if [ -f "$1" ]; then
        PID=$(cat "$1")
        if kill -0 "$PID" 2>/dev/null; then
            kill "$PID" 2>/dev/null || true
            sleep 1
            kill -9 "$PID" 2>/dev/null || true
        fi
        rm -f "$1"
    fi
}

cleanup() {
    stop_daemon "$PID_FILE"
    stop_daemon "$DOCDB_PID_FILE"
    pkill -f "./invar" 2>/dev/null || true
    rm -rf "$DOCDB_DATA_DIR"
}

# wait_for_port PORT LOG_FILE
wait_for_port() {
    for i in $(seq 1 $MAX_WAIT); do
        if command -v nc >/dev/null 2>&1; then
            nc -z localhost "$1" 2>/dev/null && return 0
        fi
        if (echo > "/dev/tcp/localhost/$1") 2>/dev/null; then
            return 0
        fi
        if [ $i -eq $MAX_WAIT ]; then
            echo "Daemon on port $1 failed to start within ${MAX_WAIT}s"
            cat "$2"
            exit 1
        fi
        sleep 1
    done
}

trap cleanup EXIT

COMMIT=${1:-$(git rev-parse --short HEAD 2>/dev/null || echo "unknown")}
VERSION=${2:-dev}

SHORT_COMMIT=${COMMIT:0:7}

echo "Building version $VERSION (commit $SHORT_COMMIT)..."
cargo build

echo "Running unit & linearizability tests..."
cargo test --workspace

echo "Starting invar daemon on port $PORT..."
./target/debug/invar --backend memory --metrics-addr localhost:9101 --http-addr localhost:8080 > "$LOG_FILE" 2>&1 &
echo $! > "$PID_FILE"

echo "Starting invar docdb daemon on port $DOCDB_PORT..."
./target/debug/invar --backend fjall --path "$DOCDB_DATA_DIR" --docdb-addr localhost:$DOCDB_PORT > "$DOCDB_LOG_FILE" 2>&1 &
echo $! > "$DOCDB_PID_FILE"

echo "Waiting for daemons to be ready..."
wait_for_port $PORT "$LOG_FILE"
wait_for_port $DOCDB_PORT "$DOCDB_LOG_FILE"

echo "Daemons are ready."
echo ""

cd test
deno test --allow-net --allow-read --allow-env
