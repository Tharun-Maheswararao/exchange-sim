#!/usr/bin/env bash
# Chaos harness on Kubernetes: kind from the host, or EKS from the loadgen pod inside the
# cluster (deploy/helm/exsim-tools). Same scenarios, replay, verifier and C++ feed handler
# as chaos/run.sh; only the stack and the fault injection differ. Faults go through the
# chaos agent on the victim's node (deploy/k8s/lib.sh):
#
#   kill      SIGKILL to the pod's main process; the kubelet restarts the container in the
#             same pod (same volumes), as for any crashed process
#   pause     SIGSTOP / SIGCONT to that process (what docker pause does on Compose)
#   partition iptables DROP on the pod's eth0, inside its network namespace: cuts
#             established connections too, like docker network disconnect
#   Postgres  outage by scaling its StatefulSet to 0, then back to 1
#
#   ITCH=/path/to/file chaos/run-k8s.sh <scenario> <runs> [paced-minutes]
#
# Environment: SHARDS (default 2), LEASE_MS (default 3000; must match the chart's
# engine.leaseTtlMs), RESET_MODE (reset, the default, or soft-reset), HELM_ARGS (passed to
# deploy/k8s/deploy.sh), SYMBOLS, RESULTS_ROOT (default build).
#
# Every run starts from a fresh deployment. Results: <RESULTS_ROOT>/chaos-k8s/<scenario>/results.jsonl.
set -uo pipefail
cd "$(dirname "$0")/.."
. deploy/k8s/lib.sh

SCENARIO=${1:?scenario}
RUNS=${2:?runs}
if [ "$SCENARIO" = 5 ]; then MINUTES=${3:-2}; else MINUTES=${3:-1}; fi
: "${ITCH:?set ITCH to the ITCH 5.0 file}"
SYMBOLS=${SYMBOLS:-AAPL,AMD,TSLA,NIO,MSFT,MU,FB,AMZN,INTC,NVDA}
LEASE_MS=${LEASE_MS:-3000}
TARGET=${TARGET:-$(in_cluster && echo in-cluster || echo kind)}
RESULTS=${RESULTS_ROOT:-build}/chaos-k8s/$SCENARIO
mkdir -p "$RESULTS"
FEED_HANDLER=build/feed-handler/exsim_subscriber
REPLAYER=replayer/build/install/replayer/bin/replayer
VERIFIER=verifier/build/install/verifier/bin/verifier

if ! in_cluster; then # build this checkout; in the cluster, the loadgen image has it all
  ./gradlew installDist -q --console=plain || exit 1
  cmake -S integration/feed-handler -B build/feed-handler ${FH_SOURCE_DIR:+-DFH_SOURCE_DIR="$FH_SOURCE_DIR"} > /dev/null || exit 1
  cmake --build build/feed-handler -j 4 > /dev/null || exit 1
  deploy/kind/up.sh images > /dev/null || exit 1 # this checkout's services, loaded into kind
fi

reset_stack() {
  deploy/k8s/deploy.sh "${RESET_MODE:-reset}" > "$RESULTS/last-reset.log" 2>&1
}

failover_ms() {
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
  echo "--- scenario $SCENARIO run $run/$RUNS ($TARGET)"
  if ! reset_stack; then echo "stack did not start (see $RESULTS/last-reset.log)"; continue; fi

  "$FEED_HANDLER" --host "$FEED_HOST" --port "$FEED_PORT" --shards "$SHARDS" --out "$OUT/feed-digests.json" --max-seconds 900 > "$OUT/feed-handler.log" 2>&1 &
  FEED_PID=$!
  "$REPLAYER" replay --itch "$ITCH" --symbols "$SYMBOLS" --gateway "$GATEWAYS" \
    --minutes "$MINUTES" --out "$OUT" > "$OUT/replay.log" 2>&1 &
  REPLAY_PID=$!

  SHARD=$((RANDOM % SHARDS))
  if [ "$SCENARIO" = 10 ]; then DELAY=$((5 + RANDOM % 11)); else DELAY=$((10 + RANDOM % 36)); fi
  VARIANT=none; VICTIM=none; FAULT_MS=0; FAILOVER=-1; EXPECT_FENCING=false; EXTRA=""; VERIFY_ARGS=""
  if [ "$SCENARIO" = 9 ]; then
    "$REPLAYER" md-subscribe --feed "$FEED_HOST:$FEED_PORT" --seconds 75 --sleep-ms 5 > "$OUT/slow-subscriber.log" 2>&1 &
  fi
  sleep "$DELAY"
  PRIMARY=$(role_node "$SHARD" PRIMARY)
  STANDBY=$(role_node "$SHARD" STANDBY)

  case "$SCENARIO" in
    baseline) ;;
    1)
      VICTIM=$PRIMARY; VARIANT=sigkill-restart
      FAULT_MS=$(now_ms); sig KILL "$VICTIM"
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      ;;
    2)
      VICTIM=$PRIMARY; PAUSE_MS=$((LEASE_MS * 3)); FAULT_MS=$(now_ms)
      if [ $((run % 2)) -eq 1 ]; then
        VARIANT=hook-open-transaction; EXPECT_FENCING=true
        "${K[@]}" exec "$VICTIM" -- sh -c "echo $PAUSE_MS > /tmp/pause-before-commit"
        FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
        sleep $((PAUSE_MS / 1000 + 2))
      else
        VARIANT=sigstop-pause
        sig STOP "$VICTIM"
        FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
        sleep $(( (PAUSE_MS - (FAILOVER > 0 ? FAILOVER : 0)) / 1000 + 1 ))
        sig CONT "$VICTIM"
      fi
      ;;
    3)
      VICTIM=$PRIMARY; VARIANT=network-partition
      FAULT_MS=$(now_ms); partition "$VICTIM" add
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      sleep $(( (LEASE_MS * 3 - (FAILOVER > 0 ? FAILOVER : 0)) / 1000 + 1 ))
      partition "$VICTIM" del
      ;;
    4)
      VICTIM=exsim-combined-$((RANDOM % 3)); VARIANT=broker-sigkill
      sig KILL "$VICTIM"
      ;;
    5)
      VICTIM=all-brokers; VARIANT=rolling-restart
      for b in 0 1 2; do
        "${K[@]}" delete pod "exsim-combined-$b" --wait=false > /dev/null
        sleep 5
        "${K[@]}" wait pod "exsim-combined-$b" --for=condition=Ready --timeout=180s > /dev/null
        sleep 20 # let it rejoin the ISR before the next one
      done
      ;;
    6)
      VICTIM=gateway-$((RANDOM % 2)); VARIANT=gateway-sigkill-clients-move
      sig KILL "$VICTIM"
      ;;
    7)
      VICTIM=md-query-service; VARIANT=sink-sigkill-restart
      sig_c KILL "$(deploy_pod md-query-service)" md-query-service
      ;;
    8)
      VICTIM=$STANDBY; VARIANT=standby-cold-restart
      sig KILL "$VICTIM"
      sleep 3
      for _ in $(seq 1 480); do
        RECOVERY=$(field "$(status "$VICTIM")" recoveryMs)
        [ -n "$RECOVERY" ] && [ "$RECOVERY" -ge 0 ] && break
        sleep 0.25
      done
      RESTORED=$(field "$(status "$VICTIM")" restoredFrom)
      EXTRA=$(printf ',"recoveryMs":%s,"restoredFromOffset":%s' "${RECOVERY:--1}" "${RESTORED:--1}")
      ;;
    9)
      VICTIM=feed-subscriber; VARIANT=slow-subscriber
      ;;
    10)
      VICTIM=$PRIMARY; VARIANT=lagging-standby
      sig STOP "$STANDBY"; sleep 30; sig CONT "$STANDBY"
      FAULT_MS=$(now_ms); sig KILL "$VICTIM"
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      ;;
    11)
      VICTIM=risk-service; VARIANT=risk-sigkill-then-kill-switch
      sig_c KILL "$(deploy_pod risk-service)" risk-service
      sleep 3
      for _ in $(seq 1 90); do curl -s --max-time 1 "$RISK/health" | grep -q UP && break; sleep 1; done
      KILLED=$((1 + RANDOM % 32))
      curl -s -X POST "$RISK/kill/$KILLED" > /dev/null
      VERIFY_ARGS="--killed-account $KILLED"
      EXTRA=$(printf ',"killedAccount":%d' "$KILLED")
      ;;
    12)
      VICTIM=postgres; VARIANT=postgres-outage-30s
      FAULT_MS=$(now_ms)
      "${K[@]}" scale statefulset postgres --replicas=0 > /dev/null
      sleep 30
      "${K[@]}" scale statefulset postgres --replicas=1 > /dev/null
      FAILOVER=$(failover_ms "$SHARD" "$FAULT_MS")
      ;;
    *) echo "unknown scenario $SCENARIO"; exit 2 ;;
  esac

  wait "$REPLAY_PID"
  NO_RESPONSE=$(sed -n 's/^no response: *\([0-9,]*\).*/\1/p' "$OUT/replay.log" | tr -d ,)
  "$VERIFIER" end-of-day --bootstrap "$BOOTSTRAP" --shards "$SHARDS" > "$OUT/end-of-day.log" 2>&1
  for _ in $(seq 1 120); do kill -0 "$FEED_PID" 2>/dev/null || break; sleep 1; done
  kill "$FEED_PID" 2>/dev/null; sleep 2; kill -9 "$FEED_PID" 2>/dev/null; wait "$FEED_PID" 2>/dev/null
  # shellcheck disable=SC2086
  "$VERIFIER" check --replay "$OUT" --expect-fencing "$EXPECT_FENCING" $VERIFY_ARGS \
    --bootstrap "$BOOTSTRAP" --shards "$SHARDS" --engines "$(engines_csv)" --pg "$PG_URL" \
    --feed-digests "$OUT/feed-digests.json" > "$OUT/verify.log" 2>&1
  VERIFY=$([ $? -eq 0 ] && echo pass || echo fail)
  if [ "$SCENARIO" = 9 ]; then
    FEED=$(curl -s --max-time 2 "$MD/feed")
    CONFLATIONS=$(field "$FEED" conflations); DISCONNECTS=$(field "$FEED" disconnects); HEAP=$(field "$FEED" maxHeapUsedMb)
    EXTRA=$(printf ',"conflations":%s,"disconnects":%s,"mdMaxHeapMb":%s' "${CONFLATIONS:-0}" "${DISCONNECTS:-0}" "${HEAP:-0}")
    if [ "${CONFLATIONS:-0}" -eq 0 ] && [ "${DISCONNECTS:-0}" -eq 0 ]; then VERIFY=fail; fi
  fi
  for p in $("${K[@]}" get pods -o name); do
    { "${K[@]}" logs "$p" --all-containers --prefix 2>&1; "${K[@]}" logs "$p" --all-containers --prefix --previous 2>/dev/null; } \
      >> "$OUT/pods.log"
  done
  gzip -f "$OUT/pods.log"
  "${K[@]}" get pods -o wide > "$OUT/pods.txt" 2>&1

  LINE=$(printf '{"scenario":"%s","target":"%s","shards":%d,"leaseMs":%d,"run":%d,"shard":%d,"victim":"%s","variant":"%s","faultDelaySec":%d,"failoverMs":%s,"noResponse":%s%s,"verify":"%s"}' \
    "$SCENARIO" "$TARGET" "$SHARDS" "$LEASE_MS" "$run" "$SHARD" "$VICTIM" "$VARIANT" "$DELAY" "$FAILOVER" "${NO_RESPONSE:-null}" "$EXTRA" "$VERIFY")
  echo "$LINE" | tee -a "$RESULTS/results.jsonl"
  [ "$VERIFY" = fail ] && grep FAIL "$OUT/verify.log"
done

touch "$RESULTS/results.jsonl"
PASSED=$(grep -c '"verify":"pass"' "$RESULTS/results.jsonl")
TOTAL=$(wc -l < "$RESULTS/results.jsonl" | tr -d ' ')
echo "scenario $SCENARIO ($TARGET): $PASSED/$TOTAL runs passed (of $RUNS started)"
[ "$PASSED" -eq "$RUNS" ] # the exit code tells a workflow step whether every run passed
