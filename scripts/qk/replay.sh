#!/usr/bin/env bash
# Replays a session recorded by record-session.sh in five situations and
# prints one table per situation. qk is restarted before each one, so its
# memory is empty and only its saved reads on disk carry over.
#
#   1. direct, cold          qk, no saved reads
#   2. direct, warm          qk, saved reads from run 1
#   3. direct, new folder    same session as if run from another folder
#   4. gateway, warm         through Switchyard, same conditions as 2
#   5. gateway, new folder   through Switchyard, a folder never seen, as 3
#
# Every request is sent with max_tokens 1: qk reads the prompt and writes one
# token. Reading is what saved reads and prompt shaping change; skipping the
# writing keeps a run to minutes.
#
# Usage: QK=... MODEL=... scripts/qk/replay.sh recordings/session1 [more qk options]
set -u
cd "$(dirname "$0")/../.."
SESSION=${1:?usage: replay.sh <session dir> [qk options]}
shift
QK=${QK:?set QK to the qk executable}
MODEL=${MODEL:?set MODEL to the model file}
QKPORT=${QKPORT:-8091}
GWPORT=${GWPORT:-4011}
RUN="$SESSION/replay-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$RUN" bin
go build -o bin/ ./cmd/... || exit 1
EXE=""
[[ -f bin/switchyard.exe ]] && EXE=.exe
FOLDER=$(cat "$SESSION/workdir.txt")
SAVED="$RUN/qk-saved"

cat > "$RUN/switchyard.yaml" <<YAML
listen: "127.0.0.1:$GWPORT"
health_check: {disabled: true}
backends:
  - name: qk
    base_url: http://127.0.0.1:$QKPORT/v1
    first_byte_timeout: 10m
    idle_timeout: 15m
    request_timeout: 60m
    max_concurrent: 1
    queue_timeout: 60m
models:
  - name: qwen4-35b-a3b
    targets: [{backend: qk, model: qwen4-35b-a3b}]
YAML

pids=()
stop_all() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null; done; pids=(); sleep 2; }
trap stop_all EXIT

QKOPTS=("$@")
# run <n> <label> <url|gateway> [qkreplay options]
run() {
  local n=$1 label=$2 url=$3
  shift 3
  stop_all
  "$QK" serve "$MODEL" --port "$QKPORT" --saved "$SAVED" "${QKOPTS[@]}" > "$RUN/qk-$n.log" 2>&1 &
  pids+=($!)
  for _ in $(seq 1 120); do curl -s -o /dev/null "http://127.0.0.1:$QKPORT/v1/models" && break; sleep 1; done
  if [[ $url == gateway ]]; then
    ./bin/switchyard$EXE serve -config "$RUN/switchyard.yaml" > "$RUN/switchyard-$n.log" 2>&1 &
    pids+=($!)
    for _ in $(seq 1 50); do curl -s -o /dev/null "http://127.0.0.1:$GWPORT/healthz" && break; sleep 0.2; done
    url="http://127.0.0.1:$GWPORT/v1"
  fi
  ./bin/qkreplay$EXE -dir "$SESSION/requests" -url "$url" -qk-log "$RUN/qk-$n.log" -label "$n. $label" "$@" \
    2> "$RUN/progress-$n.txt" | tee -a "$RUN/results.md"
}

DIRECT="http://127.0.0.1:$QKPORT/v1"
run 1 "direct, cold" "$DIRECT"
run 2 "direct, warm (saved reads from run 1)" "$DIRECT"
run 3 "direct, same session from another folder" "$DIRECT" -replace "$FOLDER=>${FOLDER}_b"
run 4 "through Switchyard, warm" gateway
run 5 "through Switchyard, from a folder never seen" gateway -replace "$FOLDER=>${FOLDER}_c"
echo "results in $RUN/results.md"
