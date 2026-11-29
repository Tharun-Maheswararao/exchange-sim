#!/usr/bin/env bash
# Chaos harness (plan section 12). Each run: fresh stack, ITCH replay in the background,
# one fault at a random time on a random shard, EndOfDay, then the verifier.
#
#   ITCH=/path/to/file chaos/run.sh <scenario> <runs> [paced-minutes]
#
# Scenarios:
#   baseline  no fault
#   1         SIGKILL the shard's primary, restart it immediately
#   2         pause the primary for 3x the lease: docker pause on even runs, the in-process
#             pause-before-commit hook (open transaction) on odd runs
#   10        pause the standby 30 s, unpause, then SIGKILL the primary
#
# Results: build/chaos/<scenario>/results.jsonl, one JSON line per run.
set -uo pipefail
cd "$(dirname "$0")/.."

SCENARIO=${1:?scenario}
RUNS=${2:?runs}
MINUTES=${3:-1}
: "${ITCH:?set ITCH to the ITCH 5.0 file}"
SYMBOLS=${SYMBOLS:-AAPL,AMD,TSLA,NIO,MSFT,MU,FB,AMZN,INTC,NVDA}
LEASE_MS=${LEASE_TTL_MS:-3000}
export LEASE_TTL_MS=$LEASE_MS
RESULTS=build/chaos/$SCENARIO
mkdir -p "$RESULTS"
COMPOSE=(docker compose --progress quiet -f deploy/compose/docker-compose.yml)

./gradlew installDist -q --console=plain || exit 1

port_of() {
  case "$1" in engine-0a) echo 9101 ;; engine-0b) echo 9102 ;; engine-1a) echo 9103 ;; engine-1b) echo 9104 ;; esac
}
nodes_of() { if [ "$1" = 0 ]; then echo "engine-0a engine-0b"; else echo "engine-1a engine-1b"; fi; }
status() { curl -s --max-time 1 "localhost:$(port_of "$1")/status"; }
field() { sed -n "s/.*\"$2\":\"\{0,1\}\([^\",}]*\).*/\1/p" <<<"$1"; }
container() { "${COMPOSE[@]}" ps -aq "$1"; }
now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }

role_node() { # role_node <shard> <PRIMARY|STANDBY>
  for n in $(nodes_of "$1"); do
    if [ "$(field "$(status "$n")" role)" = "$2" ]; then echo "$n"; return; fi
  done
}

reset_stack() {
  "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1
  "${COMPOSE[@]}" up -d --build >/dev/null 2>&1 || return 1
  for _ in $(seq 1 120); do
    local p=0
    for n in engine-0a engine-0b engine-1a engine-1b; do
      [ "$(field "$(status "$n")" role)" = PRIMARY ] && p=$((p + 1))
    done
    if [ "$p" -ge 2 ] && "${COMPOSE[@]}" logs gateway 2>/dev/null | grep -q "gateway listening"; then return 0; fi
    sleep 1
  done
  return 1
}

failover_ms() { # failover_ms <shard> <fault-epoch-ms>: wait for a promotion after the fault
  for _ in $(seq 1 240); do
    for n in $(nodes_of "$1"); do
      local s; s=$(status "$n")
      local promo; promo=$(field "$s" lastPromotionEpochMs)
      if [ "$(field "$s" role)" = PRIMARY ] && [ -n "$promo" ] && [ "$promo" -gt "$2" ]; then
        echo $((promo - $2)); return
      fi
    done
    sleep 0.25
  done
  echo -1
}

for run in $(seq 1 "$RUNS"); do
  OUT=$RESULTS/run-$run
  rm -rf "$OUT"; mkdir -p "$OUT"
  echo "--- scenario $SCENARIO run $run/$RUNS"
  if ! reset_stack; then echo "stack did not start"; continue; fi

  replayer/build/install/replayer/bin/replayer replay --itch "$ITCH" --symbols "$SYMBOLS" \
    --minutes "$MINUTES" --out "$OUT" > "$OUT/replay.log" 2>&1 &
  REPLAY_PID=$!

  SHARD=$((RANDOM % 2))
  # Scenario 10 spends 30 s pausing the standby first, so it starts earlier: the kill
  # still lands while orders are flowing.
  if [ "$SCENARIO" = 10 ]; then DELAY=$((5 + RANDOM % 11)); else DELAY=$((10 + RANDOM % 36)); fi
  VARIANT=none; VICTIM=none; FAULT_MS=0; FAILOVER=-1; EXPECT_FENCING=false
  sleep "$DELAY"
  PRIMARY=$(role_node "$SHARD" PRIMARY)
  STANDBY=$(role_node "$SHARD" STANDBY)

  case "$SCENARIO" in
    baseline) ;;
    1)
      VICTIM=$PRIMARY; VARIANT=sigkill-restart
      FAULT_MS=$(now_ms)
      docker kill "$(container "$VICTIM")" >/dev/null
      sleep 1
      docker start "$(container "$VICTIM")" >/dev/null
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      ;;
    2)
      VICTIM=$PRIMARY
      PAUSE_MS=$((LEASE_MS * 3))
      FAULT_MS=$(now_ms)
      if [ $((run % 2)) -eq 1 ]; then
        VARIANT=hook-open-transaction; EXPECT_FENCING=true
        docker exec "$(container "$VICTIM")" sh -c "echo $PAUSE_MS > /tmp/pause-before-commit"
        FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
        sleep $((PAUSE_MS / 1000 + 2))
      else
        VARIANT=docker-pause
        docker pause "$(container "$VICTIM")" >/dev/null
        FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
        sleep $(( (PAUSE_MS - (FAILOVER > 0 ? FAILOVER : 0)) / 1000 + 1 ))
        docker unpause "$(container "$VICTIM")" >/dev/null
      fi
      ;;
    10)
      VICTIM=$PRIMARY; VARIANT=lagging-standby
      docker pause "$(container "$STANDBY")" >/dev/null
      sleep 30
      docker unpause "$(container "$STANDBY")" >/dev/null
      FAULT_MS=$(now_ms)
      docker kill "$(container "$VICTIM")" >/dev/null
      sleep 1
      docker start "$(container "$VICTIM")" >/dev/null
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      ;;
    *) echo "unknown scenario $SCENARIO"; exit 2 ;;
  esac

  wait "$REPLAY_PID"
  NO_RESPONSE=$(sed -n 's/^no response: *\([0-9,]*\).*/\1/p' "$OUT/replay.log" | tr -d ,)
  verifier/build/install/verifier/bin/verifier end-of-day > /dev/null
  verifier/build/install/verifier/bin/verifier check --replay "$OUT" --expect-fencing "$EXPECT_FENCING" \
    > "$OUT/verify.log" 2>&1
  VERIFY=$([ $? -eq 0 ] && echo pass || echo fail)
  "${COMPOSE[@]}" logs engine-0a engine-0b engine-1a engine-1b > "$OUT/engines.log" 2>&1

  LINE=$(printf '{"scenario":"%s","run":%d,"shard":%d,"victim":"%s","variant":"%s","faultDelaySec":%d,"failoverMs":%s,"noResponse":%s,"verify":"%s"}' \
    "$SCENARIO" "$run" "$SHARD" "$VICTIM" "$VARIANT" "$DELAY" "$FAILOVER" "${NO_RESPONSE:-null}" "$VERIFY")
  echo "$LINE" | tee -a "$RESULTS/results.jsonl"
  [ "$VERIFY" = fail ] && grep FAIL "$OUT/verify.log"
done

PASSED=$(grep -c '"verify":"pass"' "$RESULTS/results.jsonl" 2>/dev/null || echo 0)
TOTAL=$(wc -l < "$RESULTS/results.jsonl" | tr -d ' ')
echo "scenario $SCENARIO: $PASSED/$TOTAL runs passed"
