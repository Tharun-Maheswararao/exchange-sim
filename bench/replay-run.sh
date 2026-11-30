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
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d --build
echo "waiting for the gateway..."
for _ in $(seq 1 120); do
  if [ "$("${COMPOSE[@]}" logs gateway-a gateway-b 2>/dev/null | grep -c "listening on")" -ge 2 ]; then
    break
  fi
  sleep 1
done
echo "waiting for a primary on every shard..."
for _ in $(seq 1 120); do
  primaries=0
  for port in 9101 9102 9103 9104; do
    if curl -s --max-time 1 "localhost:$port/status" | grep -q '"role":"PRIMARY"'; then
      primaries=$((primaries + 1))
    fi
  done
  [ "$primaries" -ge 2 ] && break
  sleep 1
done
mkdir -p "$OUT"
replayer/build/install/replayer/bin/replayer replay --itch "$ITCH" --out "$OUT" "$@"
"${COMPOSE[@]}" logs engine-0a engine-0b engine-1a engine-1b > "$OUT/engines.log" 2>&1
