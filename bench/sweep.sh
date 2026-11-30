#!/usr/bin/env bash
# Local benchmarks (plan section 15): batch-size trade-off and burst behaviour.
#
#   ITCH=/path/to/12302019.NASDAQ_ITCH50 bench/sweep.sh <out-root> [caps] [speeds]
#
# For every engine batch cap × replay speed: a fresh stack, the pre-market fast-forwarded,
# then the first minute after the open paced at that speed (open loop, so queueing shows
# up in latency). Records the client-observed latency (replayer), the per-stage breakdown
# (gateway /stages) and the engines' transaction counts, then summarizes them with
# bench/summarize.py into <out-root>/SUMMARY.md.
set -uo pipefail
cd "$(dirname "$0")/.."

: "${ITCH:?set ITCH to the ITCH 5.0 file}"
ROOT=${1:?usage: sweep.sh <out-root> [caps] [speeds]}
CAPS=${2:-16 128 1024 2048}
SPEEDS=${3:-1 5}
SYMBOLS=${SYMBOLS:-AAPL,AMD,TSLA,NIO,MSFT,MU,FB,AMZN,INTC,NVDA}
mkdir -p "$ROOT"

for speed in $SPEEDS; do
  for cap in $CAPS; do
    OUT=$ROOT/cap-$cap-x$speed
    echo "--- batch cap $cap, speed ${speed}x -> $OUT"
    rm -rf "$OUT"
    BATCH_MAX_RECORDS=$cap bench/replay-run.sh "$OUT" --symbols "$SYMBOLS" --minutes 1 --speed "$speed" \
      > "$ROOT/cap-$cap-x$speed.log" 2>&1 || { echo "run failed (see $ROOT/cap-$cap-x$speed.log)"; continue; }
    sleep 3 # let the last reports land in the stage histograms
    curl -s localhost:9201/stages > "$OUT/stages-a.json"
    curl -s localhost:9202/stages > "$OUT/stages-b.json"
    for port in 9101 9102 9103 9104; do curl -s "localhost:$port/status"; echo; done > "$OUT/engines.jsonl"
    grep -E "orders sent|no response|p50" "$OUT/summary.txt" 2>/dev/null | sed 's/^/    /'
  done
done
python3 bench/summarize.py "$ROOT" > "$ROOT/SUMMARY.md" && cat "$ROOT/SUMMARY.md"
