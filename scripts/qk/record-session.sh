#!/usr/bin/env bash
# Records a real OpenCode session through Switchyard in front of qk.
#
# qk serves the model, Switchyard sits in front of it with record_dir set,
# and OpenCode runs one agent task against Switchyard. Every request OpenCode
# sends is saved, as sent, in <out>/requests, ready for replay.sh.
#
# OpenCode runs in a throw-away folder with its own config, data and state
# folders: your OpenCode settings and sessions are neither read nor changed
# (it still lists the skills of your home folder in its prompt). Shell
# commands and web access are denied; it may only write files in that folder.
# The same setup as qk's own gates/e4_opencode.sh.
#
# qk keeps its saved reads in <out>/qk-saved, not in its usual folder next to
# the model, so this run starts cold and touches nothing of yours.
#
# The recordings contain the full prompts. Keep them local (recordings/ is
# ignored by git).
#
# Usage (Git Bash, from the repository root):
#   QK=/path/to/qk.exe MODEL=/path/to/Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf \
#     scripts/qk/record-session.sh recordings/session1 [more qk options]
set -u
cd "$(dirname "$0")/../.."
OUT=${1:?usage: record-session.sh <output dir> [qk options]}
shift
QK=${QK:?set QK to the qk executable}
MODEL=${MODEL:?set MODEL to the model file}
QKPORT=${QKPORT:-8090}
GWPORT=${GWPORT:-4010}
TASK=${TASK:-"Lis le fichier notes.txt. Crée ensuite un fichier quiz.py : un quiz en Python d au moins 60 lignes sur les capitales du monde, qui pose dix questions et compte les points. Enfin, crée un fichier reponse.txt qui contient seulement le nom de la capitale citée dans notes.txt."}

command -v opencode > /dev/null || { echo "opencode not found"; exit 1; }
mkdir -p "$OUT/requests" bin
go build -o bin/ ./cmd/... || exit 1
EXE=""
[[ -f bin/switchyard.exe ]] && EXE=.exe

T=$(mktemp -d)
mkdir -p "$T/projet" "$T/config" "$T/data" "$T/state"
cat > "$T/projet/opencode.json" <<JSON
{
  "\$schema": "https://opencode.ai/config.json",
  "provider": {
    "switchyard": {
      "npm": "@ai-sdk/openai-compatible",
      "name": "Switchyard in front of qk",
      "options": { "baseURL": "http://127.0.0.1:$GWPORT/v1", "apiKey": "not-needed" },
      "models": { "qwen4-35b-a3b": { "name": "Qwen4 35B A3B", "limit": { "context": 65536, "output": 4096 } } }
    }
  },
  "model": "switchyard/qwen4-35b-a3b",
  "small_model": "switchyard/qwen4-35b-a3b",
  "share": "disabled",
  "autoupdate": false,
  "permission": { "bash": "deny", "webfetch": "deny", "edit": "allow" }
}
JSON
echo "note de test : la capitale de l'Australie est Canberra." > "$T/projet/notes.txt"
# The folder as OpenCode writes it in its prompt, for replay.sh -replace.
cygpath -w "$T/projet" > "$OUT/workdir.txt" 2>/dev/null || echo "$T/projet" > "$OUT/workdir.txt"

cat > "$OUT/switchyard.yaml" <<YAML
listen: "127.0.0.1:$GWPORT"
record_dir: "$OUT/requests"
# qk answers one connection at a time: a health probe would wait behind a
# generation and mark qk down while it works. Probes stay off in front of qk.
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

"$QK" serve "$MODEL" --port "$QKPORT" --saved "$OUT/qk-saved" "$@" > "$OUT/qk.log" 2>&1 &
QKPID=$!
./bin/switchyard$EXE serve -config "$OUT/switchyard.yaml" > "$OUT/switchyard.log" 2>&1 &
GWPID=$!
cleanup() { kill "$GWPID" "$QKPID" 2>/dev/null; rm -rf "$T"; }
trap cleanup EXIT
for _ in $(seq 1 120); do curl -s -o /dev/null "http://127.0.0.1:$QKPORT/v1/models" && break; sleep 1; done

echo "OpenCode $(opencode --version 2>/dev/null) -> Switchyard :$GWPORT -> qk :$QKPORT"
START=$(date +%s)
(cd "$T/projet" && XDG_CONFIG_HOME="$(cygpath -w "$T/config")" XDG_DATA_HOME="$(cygpath -w "$T/data")" XDG_STATE_HOME="$(cygpath -w "$T/state")" \
  timeout "${LIMIT:-3600}" opencode run --pure --print-logs --log-level INFO -m switchyard/qwen4-35b-a3b "$TASK" \
  < /dev/null > "$OLDPWD/$OUT/opencode.txt" 2>&1)
echo "OpenCode finished (code $?) after $(( $(date +%s) - START )) s"
echo "files written by the agent: $(ls "$T/projet" | tr '\n' ' ')"
echo "requests recorded: $(ls "$OUT/requests" | wc -l)"
echo "--- what qk read"
grep -a "read in\|resumed from disk\|saved to disk" "$OUT/qk.log"
