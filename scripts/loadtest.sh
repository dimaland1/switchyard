#!/usr/bin/env bash
# Measures what the gateway adds on top of a backend.
#
# Every scenario runs the same load twice: straight to mockllm, then through
# Switchyard in front of the same mockllm. mockllm answers instantly (or with
# a fixed delay), so the difference is the gateway's own cost, not a model's.
#
# Requirements: Go, and for the "full" scenario PostgreSQL and NATS from the
# compose stack: docker compose up -d postgres nats
#
# Usage: scripts/loadtest.sh [duration]     (default 20s per run)
set -euo pipefail
cd "$(dirname "$0")/.."

DUR=${1:-20s}
# Relative on purpose: on Windows, Git Bash rewrites absolute paths that
# contain a ";" before passing them to Go.
BIN=./bin
TMP=$(mktemp -d)
mkdir -p "$BIN"
go build -o "$BIN/" ./cmd/...
EXE=""
[[ -f "$BIN/switchyard.exe" ]] && EXE=.exe

pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done; rm -rf "$TMP"; }
trap cleanup EXIT

start() { "$@" >"$TMP/$(basename "$1").$RANDOM.log" 2>&1 & pids+=($!); }
wait_http() { for _ in $(seq 1 50); do curl -s -o /dev/null "$1" && return 0; sleep 0.2; done; echo "not up: $1" >&2; exit 1; }

# Backends: one instant, one that behaves like a (fast) model.
start "$BIN/mockllm$EXE" -listen 127.0.0.1:9101 -tokens 16
start "$BIN/mockllm$EXE" -listen 127.0.0.1:9102 -tokens 32 -ttft 50ms -token-delay 10ms
wait_http http://127.0.0.1:9101/v1/models
wait_http http://127.0.0.1:9102/v1/models

backends() {
  cat <<EOF
backends:
  - {name: instant, base_url: http://127.0.0.1:9101/v1}
  - {name: paced, base_url: http://127.0.0.1:9102/v1}
models:
  - {name: chat, targets: [{backend: instant, model: mock-model}]}
  - {name: paced, targets: [{backend: paced, model: mock-model}]}
EOF
}

# Static gateway: no database, no key, logs to a file.
{ echo 'listen: "127.0.0.1:4100"'; echo 'log_level: warn'; backends; } >"$TMP/static.yaml"
start "$BIN/switchyard$EXE" serve -config "$TMP/static.yaml"
wait_http http://127.0.0.1:4100/healthz

# Full gateway: database keys, usage records, outbox relay to NATS.
FULL=0
if curl -s -o /dev/null http://127.0.0.1:8222 2>/dev/null || nc -z 127.0.0.1 4222 2>/dev/null; then FULL=1; fi
DB=${SWITCHYARD_DATABASE_URL:-postgres://switchyard:switchyard@127.0.0.1:5432/switchyard?sslmode=disable}
if [[ $FULL == 1 ]]; then
  { echo 'listen: "127.0.0.1:4200"'; echo 'admin_listen: "127.0.0.1:4201"'; echo 'log_level: warn'
    echo "database: {url: \"$DB\", migrate_on_start: true}"
    echo 'events: {nats_url: "nats://127.0.0.1:4222"}'; backends; } >"$TMP/full.yaml"
  start "$BIN/switchyard$EXE" serve -config "$TMP/full.yaml"
  wait_http http://127.0.0.1:4200/healthz
  KEY=$("$BIN/switchyard$EXE" keys create -config "$TMP/full.yaml" -name "loadtest-$(date +%s)" -rpm 0 2>/dev/null)
fi

lg() { "$BIN/loadgen$EXE" -d "$DUR" -markdown "$@"; }
metric() { curl -s http://127.0.0.1:4201/metrics | awk -v m="$1" '$1 == m {print $2}'; }

echo
echo "| run | workers | requests | req/s | mean ms | p50 ms | p90 ms | p99 ms | first chunk p50 ms | first chunk p99 ms | failed |"
echo "|---|---|---|---|---|---|---|---|---|---|---|"
lg -label "direct, instant backend"        -url http://127.0.0.1:9101/v1 -model mock-model -c 1
lg -label "gateway, instant backend"       -url http://127.0.0.1:4100/v1 -c 1
lg -label "direct, instant backend"        -url http://127.0.0.1:9101/v1 -model mock-model -c 64
lg -label "gateway, instant backend"       -url http://127.0.0.1:4100/v1 -c 64
if [[ $FULL == 1 ]]; then
  lg -label "gateway + keys, usage, events" -url http://127.0.0.1:4200/v1 -key "$KEY" -c 64
  sleep 3
  W1=$(metric switchyard_usage_written_total); D1=$(metric switchyard_usage_dropped_total)
fi
lg -label "direct, instant, stream"        -url http://127.0.0.1:9101/v1 -model mock-model -c 64 -stream
lg -label "gateway, instant, stream"       -url http://127.0.0.1:4100/v1 -c 64 -stream
lg -label "direct, paced, stream"          -url http://127.0.0.1:9102/v1 -model mock-model -c 64 -stream
lg -label "gateway, paced, stream"         -url http://127.0.0.1:4100/v1 -model paced -c 64 -stream

if [[ $FULL == 1 ]]; then
  lg -label "gateway + keys, usage, events, paced, stream" -url http://127.0.0.1:4200/v1 -key "$KEY" -model paced -c 64 -stream
  sleep 3
  W2=$(metric switchyard_usage_written_total); D2=$(metric switchyard_usage_dropped_total)
  echo
  echo "usage records, instant backend run (includes warm-up): written $W1, dropped $D1"
  echo "usage records, paced run (includes warm-up): written $((W2 - W1)), dropped $((D2 - D1))"
  echo "outbox backlog after both runs: $(metric switchyard_outbox_backlog)"
fi
