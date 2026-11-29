#!/usr/bin/env bash
# Runs one replay against a fresh Compose stack.
#
#   ITCH=/path/to/12302019.NASDAQ_ITCH50 bench/replay-run.sh <out-dir> [replayer options...]
#
# Environment: ITCH (required), BATCH_MAX_RECORDS (engine batch cap, default 2048).
# Every run starts from empty topics: a second replay against old state would be
# rejected as duplicates.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${ITCH:?set ITCH to the ITCH 5.0 file}"
OUT=${1:?usage: replay-run.sh <out-dir> [replayer options...]}
shift
COMPOSE=(docker compose --progress quiet -f deploy/compose/docker-compose.yml)

./gradlew installDist -q --console=plain
"${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d --build
echo "waiting for the gateway..."
for _ in $(seq 1 120); do
  if "${COMPOSE[@]}" logs gateway 2>/dev/null | grep -q "gateway listening"; then
    break
  fi
  sleep 1
done
mkdir -p "$OUT"
replayer/build/install/replayer/bin/replayer replay --itch "$ITCH" --out "$OUT" "$@"
"${COMPOSE[@]}" logs --no-log-prefix engine-0 engine-1 > "$OUT/engines.log" 2>&1
