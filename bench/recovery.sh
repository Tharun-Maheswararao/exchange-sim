#!/usr/bin/env bash
# Cold-restart recovery time (plan section 15): snapshot + replay versus full replay.
#
#   ITCH=/path/to/12302019.NASDAQ_ITCH50 bench/recovery.sh <out-root> [minutes] [speed]
#
# Two runs on a fresh stack each: snapshots on (the default) and off (SNAPSHOT_DIR empty).
# Each replays <minutes> of the open at <speed>, then SIGKILLs shard 1's standby, starts it
# again and reads how long it took to catch up with the log (from process start to a lag
# of at most 100 events; /status recoveryMs). Results: <out-root>/recovery.jsonl.
set -uo pipefail
cd "$(dirname "$0")/.."

: "${ITCH:?set ITCH to the ITCH 5.0 file}"
ROOT=${1:?usage: recovery.sh <out-root> [minutes] [speed]}
MINUTES=${2:-5}
SPEED=${3:-5}
SYMBOLS=${SYMBOLS:-AAPL,AMD,TSLA,NIO,MSFT,MU,FB,AMZN,INTC,NVDA}
COMPOSE=(docker compose --progress quiet -f deploy/compose/docker-compose.yml)
mkdir -p "$ROOT"
: > "$ROOT/recovery.jsonl"

field() { sed -n "s/.*\"$2\":\"\{0,1\}\([^,\"}]*\).*/\1/p" <<< "$1"; }

for mode in snapshot full-replay; do
  OUT=$ROOT/$mode
  echo "--- $mode: $MINUTES minutes at ${SPEED}x"
  if [ "$mode" = full-replay ]; then export SNAPSHOT_DIR=; else unset SNAPSHOT_DIR; fi
  bench/replay-run.sh "$OUT" --symbols "$SYMBOLS" --minutes "$MINUTES" --speed "$SPEED" > "$ROOT/$mode.log" 2>&1 \
    || { echo "replay failed (see $ROOT/$mode.log)"; continue; }

  # Shard 1 is engine-1a (9103) and engine-1b (9104): kill whichever is standby.
  if curl -s localhost:9103/status | grep -q '"role":"STANDBY"'; then VICTIM=engine-1a; PORT=9103; else VICTIM=engine-1b; PORT=9104; fi
  LOG_END=$(field "$(curl -s localhost:$PORT/status)" lastOffset)
  "${COMPOSE[@]}" kill -s KILL "$VICTIM" > /dev/null
  "${COMPOSE[@]}" start "$VICTIM" > /dev/null
  REC=-1
  for _ in $(seq 1 300); do
    ST=$(curl -s --max-time 1 localhost:$PORT/status || true)
    REC=$(field "$ST" recoveryMs)
    if [ -n "$REC" ] && [ "$REC" -ge 0 ] 2>/dev/null; then break; fi
    sleep 1
  done
  RESTORED=$(field "$ST" restoredFrom)
  LINE=$(printf '{"mode":"%s","minutes":%s,"speed":%s,"victim":"%s","logEnd":%s,"restoredFromOffset":%s,"recoveryMs":%s}' \
    "$mode" "$MINUTES" "$SPEED" "$VICTIM" "${LOG_END:-null}" "${RESTORED:-null}" "${REC:-null}")
  echo "$LINE" | tee -a "$ROOT/recovery.jsonl"
done
unset SNAPSHOT_DIR
