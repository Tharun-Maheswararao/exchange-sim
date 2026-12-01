#!/usr/bin/env bash
# Chaos harness (plan section 12). Each run: fresh stack, ITCH replay in the background,
# one fault at a random time on a random shard, EndOfDay, then the verifier.
#
#   ITCH=/path/to/file chaos/run.sh <scenario> <runs> [paced-minutes]
#
# Scenarios (plan section 12.2):
#   baseline  no fault
#   1         SIGKILL the shard's primary, restart it immediately
#   2         pause the primary for 3x the lease: docker pause on even runs, the in-process
#             pause-before-commit hook (open transaction) on odd runs
#   3         network-partition the primary from Kafka and Postgres for 3x the lease
#   4         SIGKILL one Kafka broker, restart it after 15 s
#   5         rolling restart of all three brokers (2 paced minutes by default)
#   6         SIGKILL one gateway, restart it after 5 s: its clients move to the other gateway
#   7         SIGKILL the market data / fills sink service mid-stream, restart after 2 s
#   8         SIGKILL the standby; it cold-restarts from a snapshot
#   9         slow market data subscriber (5 ms per frame): conflation, then disconnect
#   10        pause the standby 30 s, unpause, then SIGKILL the primary
#   11        SIGKILL the risk service, restart it, then use the kill switch on one account
#   12        stop Postgres for 30 s (leases cannot be renewed: safe halt, then recovery)
#
# Results: build/chaos/<scenario>/results.jsonl, one JSON line per run.
set -uo pipefail
cd "$(dirname "$0")/.."

SCENARIO=${1:?scenario}
RUNS=${2:?runs}
if [ "$SCENARIO" = 5 ]; then MINUTES=${3:-2}; else MINUTES=${3:-1}; fi
: "${ITCH:?set ITCH to the ITCH 5.0 file}"
SYMBOLS=${SYMBOLS:-AAPL,AMD,TSLA,NIO,MSFT,MU,FB,AMZN,INTC,NVDA}
LEASE_MS=${LEASE_TTL_MS:-3000}
export LEASE_TTL_MS=$LEASE_MS
RESULTS=build/chaos/$SCENARIO
mkdir -p "$RESULTS"
COMPOSE=(docker compose --progress quiet -f deploy/compose/docker-compose.yml)

./gradlew installDist -q --console=plain || exit 1
# The C++ feed handler (check 7): built on itch_feed_handler's books. FH_SOURCE_DIR may
# point at a local checkout; otherwise CMake fetches the pinned commit.
FEED_HANDLER=build/feed-handler/exsim_subscriber
cmake -S integration/feed-handler -B build/feed-handler ${FH_SOURCE_DIR:+-DFH_SOURCE_DIR="$FH_SOURCE_DIR"} \
  > /dev/null || exit 1
cmake --build build/feed-handler -j 4 > /dev/null || exit 1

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
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1
  "${COMPOSE[@]}" up -d --build >/dev/null 2>&1 || return 1
  for _ in $(seq 1 120); do
    local p=0
    for n in engine-0a engine-0b engine-1a engine-1b; do
      [ "$(field "$(status "$n")" role)" = PRIMARY ] && p=$((p + 1))
    done
    if [ "$p" -ge 2 ] && [ "$("${COMPOSE[@]}" logs gateway-a gateway-b 2>/dev/null | grep -c "listening on")" -ge 2 ]; then return 0; fi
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

  # Subscribes before the first order and stays on the feed all day, reconnecting if the
  # feed service restarts. Exits by itself after EndOfDay on every shard.
  "$FEED_HANDLER" --port 7100 --shards 2 --out "$OUT/feed-digests.json" --max-seconds 900 \
    > "$OUT/feed-handler.log" 2>&1 &
  FEED_PID=$!

  replayer/build/install/replayer/bin/replayer replay --itch "$ITCH" --symbols "$SYMBOLS" \
    --minutes "$MINUTES" --out "$OUT" > "$OUT/replay.log" 2>&1 &
  REPLAY_PID=$!

  SHARD=$((RANDOM % 2))
  # Scenario 10 spends 30 s pausing the standby first, so it starts earlier: the kill
  # still lands while orders are flowing.
  if [ "$SCENARIO" = 10 ]; then DELAY=$((5 + RANDOM % 11)); else DELAY=$((10 + RANDOM % 36)); fi
  VARIANT=none; VICTIM=none; FAULT_MS=0; FAILOVER=-1; EXPECT_FENCING=false; EXTRA=""; VERIFY_ARGS=""
  if [ "$SCENARIO" = 9 ]; then
    replayer/build/install/replayer/bin/replayer md-subscribe --seconds 75 --sleep-ms 5 \
      > "$OUT/slow-subscriber.log" 2>&1 &
  fi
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
    3)
      VICTIM=$PRIMARY; VARIANT=network-partition
      NET=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$(container "$VICTIM")")
      FAULT_MS=$(now_ms)
      docker network disconnect "$NET" "$(container "$VICTIM")"
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      sleep $(( (LEASE_MS * 3 - (FAILOVER > 0 ? FAILOVER : 0)) / 1000 + 1 ))
      docker network connect --alias "$VICTIM" "$NET" "$(container "$VICTIM")"
      ;;
    4)
      VICTIM=kafka$((1 + RANDOM % 3)); VARIANT=broker-sigkill
      docker kill "$(container "$VICTIM")" >/dev/null
      sleep 15
      docker start "$(container "$VICTIM")" >/dev/null
      ;;
    5)
      VICTIM=all-brokers; VARIANT=rolling-restart
      for b in kafka1 kafka2 kafka3; do
        docker restart -t 10 "$(container "$b")" >/dev/null
        sleep 20 # let it rejoin the ISR before the next one
      done
      ;;
    8)
      VICTIM=$STANDBY; VARIANT=standby-cold-restart
      docker kill "$(container "$VICTIM")" >/dev/null
      sleep 1
      docker start "$(container "$VICTIM")" >/dev/null
      for _ in $(seq 1 240); do
        RECOVERY=$(field "$(status "$VICTIM")" recoveryMs)
        [ -n "$RECOVERY" ] && [ "$RECOVERY" -ge 0 ] && break
        sleep 0.25
      done
      RESTORED=$(field "$(status "$VICTIM")" restoredFrom)
      EXTRA=$(printf ',"recoveryMs":%s,"restoredFromOffset":%s' "${RECOVERY:--1}" "${RESTORED:--1}")
      ;;
    6)
      if [ $((RANDOM % 2)) -eq 0 ]; then VICTIM=gateway-a; else VICTIM=gateway-b; fi
      VARIANT=gateway-sigkill-clients-move
      docker kill "$(container "$VICTIM")" >/dev/null
      sleep 5
      docker start "$(container "$VICTIM")" >/dev/null
      ;;
    7)
      VICTIM=md-query-service; VARIANT=sink-sigkill-restart
      docker kill "$(container "$VICTIM")" >/dev/null
      sleep 2
      docker start "$(container "$VICTIM")" >/dev/null
      ;;
    9)
      VICTIM=feed-subscriber; VARIANT=slow-subscriber
      ;;
    11)
      VICTIM=risk-service; VARIANT=risk-sigkill-then-kill-switch
      docker kill "$(container "$VICTIM")" >/dev/null
      sleep 3
      docker start "$(container "$VICTIM")" >/dev/null
      for _ in $(seq 1 60); do curl -s --max-time 1 localhost:8081/health | grep -q UP && break; sleep 1; done
      KILLED=$((1 + RANDOM % 32))
      curl -s -X POST "localhost:8081/kill/$KILLED" >/dev/null
      VERIFY_ARGS="--killed-account $KILLED"
      EXTRA=$(printf ',"killedAccount":%d' "$KILLED")
      ;;
    12)
      VICTIM=postgres; VARIANT=postgres-outage-30s
      FAULT_MS=$(now_ms)
      docker stop -t 0 "$(container postgres)" >/dev/null
      sleep 30
      docker start "$(container postgres)" >/dev/null
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      ;;
    *) echo "unknown scenario $SCENARIO"; exit 2 ;;
  esac

  wait "$REPLAY_PID"
  NO_RESPONSE=$(sed -n 's/^no response: *\([0-9,]*\).*/\1/p' "$OUT/replay.log" | tr -d ,)
  verifier/build/install/verifier/bin/verifier end-of-day > "$OUT/end-of-day.log" 2>&1
  # The feed handler exits once the EndOfDay digests and cancels have arrived.
  for _ in $(seq 1 120); do kill -0 "$FEED_PID" 2>/dev/null || break; sleep 1; done
  kill "$FEED_PID" 2>/dev/null; sleep 2; kill -9 "$FEED_PID" 2>/dev/null; wait "$FEED_PID" 2>/dev/null
  # shellcheck disable=SC2086
  verifier/build/install/verifier/bin/verifier check --replay "$OUT" --expect-fencing "$EXPECT_FENCING" $VERIFY_ARGS \
    --feed-digests "$OUT/feed-digests.json" \
    > "$OUT/verify.log" 2>&1
  VERIFY=$([ $? -eq 0 ] && echo pass || echo fail)
  if [ "$SCENARIO" = 9 ]; then
    FEED=$(curl -s --max-time 2 localhost:8082/feed)
    CONFLATIONS=$(field "$FEED" conflations); DISCONNECTS=$(field "$FEED" disconnects); HEAP=$(field "$FEED" maxHeapUsedMb)
    EXTRA=$(printf ',"conflations":%s,"disconnects":%s,"mdMaxHeapMb":%s' "${CONFLATIONS:-0}" "${DISCONNECTS:-0}" "${HEAP:-0}")
    echo "slow subscriber: $(cat "$OUT/slow-subscriber.log")" >> "$OUT/verify.log"
    if [ "${CONFLATIONS:-0}" -eq 0 ] && [ "${DISCONNECTS:-0}" -eq 0 ]; then VERIFY=fail; fi
  fi
  "${COMPOSE[@]}" logs engine-0a engine-0b engine-1a engine-1b > "$OUT/engines.log" 2>&1
  "${COMPOSE[@]}" logs gateway-a gateway-b risk-service md-query-service > "$OUT/services.log" 2>&1
  "${COMPOSE[@]}" logs kafka1 kafka2 kafka3 2>&1 | gzip > "$OUT/brokers.log.gz"
  if [ "$VERIFY" != pass ]; then
    # Transaction coordinator state, for diagnosing transactions stuck in PREPARE_*.
    "${COMPOSE[@]}" exec -T kafka1 /opt/kafka/bin/kafka-transactions.sh --bootstrap-server kafka1:9092 list \
      > "$OUT/transactions.txt" 2>&1 || true
    for t in engine-shard-0 engine-shard-1; do
      "${COMPOSE[@]}" exec -T kafka1 /opt/kafka/bin/kafka-transactions.sh --bootstrap-server kafka1:9092 \
        describe --transactional-id "$t" >> "$OUT/transactions.txt" 2>&1 || true
    done
  fi

  LINE=$(printf '{"scenario":"%s","run":%d,"shard":%d,"victim":"%s","variant":"%s","faultDelaySec":%d,"failoverMs":%s,"noResponse":%s%s,"verify":"%s"}' \
    "$SCENARIO" "$run" "$SHARD" "$VICTIM" "$VARIANT" "$DELAY" "$FAILOVER" "${NO_RESPONSE:-null}" "$EXTRA" "$VERIFY")
  echo "$LINE" | tee -a "$RESULTS/results.jsonl"
  [ "$VERIFY" = fail ] && grep FAIL "$OUT/verify.log"
done

PASSED=$(grep -c '"verify":"pass"' "$RESULTS/results.jsonl" 2>/dev/null || echo 0)
TOTAL=$(wc -l < "$RESULTS/results.jsonl" | tr -d ' ')
echo "scenario $SCENARIO: $PASSED/$TOTAL runs passed"
