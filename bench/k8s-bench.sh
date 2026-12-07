#!/usr/bin/env bash
# Benchmarks on Kubernetes (plan section 15): from the loadgen pod on EKS, or from the host
# against kind (2 shards at most there).
#
#   bench/k8s-bench.sh sweep    "<shard counts>" "<speeds>"   throughput and shard scaling
#   bench/k8s-bench.sh batch    "<batch caps>" <speed>        batch-size trade-off (SHARDS shards)
#   bench/k8s-bench.sh failover "<lease TTLs in ms>" <runs>   chaos scenarios 1 and 10 per lease
#
# sweep: for each shard count, replays the open at each speed in turn (open loop) and stops
#   raising the speed once p99 exceeds P99_LIMIT_MS or any order goes unanswered.
# Every point starts from fresh topics, tables and snapshots (deploy.sh soft-reset: the Kafka
# brokers stay up). Results: <RESULTS_ROOT>/bench/<mode>/points.jsonl, one line per point
# (bench/k8s_point.py), next to each point's directory.
#
# Environment: ITCH, SYMBOLS (default: the 40 most active symbols before 10:00),
# PACED_SECONDS (wall-clock length of the paced phase, default 60: speed × 1 minute of ITCH
# time, at most the 30 minutes up to 10:00), P99_LIMIT_MS (default 250), SHARDS (batch,
# default 4), PIPELINE (sweep: engine.pipelineCommits values to compare, default "false"),
# HELM_ARGS, RESULTS_ROOT (default build).
set -uo pipefail
cd "$(dirname "$0")/.."
. deploy/k8s/lib.sh

MODE=${1:?usage: k8s-bench.sh sweep|batch|failover ...}
: "${ITCH:?set ITCH to the ITCH 5.0 file}"
SYMBOLS=${SYMBOLS:-SVRA,AMD,TSLA,AAPL,NIO,MSFT,SPY,MU,FB,QQQ,SAVA,ROKU,AMZN,MIK,RAD,IWM,INTC,TQQQ,WVE,LK,NVDA,TVIX,NUGT,ONTX,CSCO,VXX,QCOM,BABA,SBUX,PYPL,XLK,IYR,BYND,TTD,XLE,AMAT,UVXY,DIS,SNAP,LYFT}
PACED_SECONDS=${PACED_SECONDS:-60}
P99_LIMIT_MS=${P99_LIMIT_MS:-250}
BASE_HELM_ARGS=${HELM_ARGS:-}
ROOT=${RESULTS_ROOT:-build}/bench/$MODE
mkdir -p "$ROOT"
REPLAYER=replayer/build/install/replayer/bin/replayer

environment() { # what the results were measured on
  {
    date -u +"%Y-%m-%dT%H:%M:%SZ"
    kubectl get nodes -L node.kubernetes.io/instance-type,exsim/role,eks.amazonaws.com/capacityType 2>&1
    helm get values exsim -n "$NS" -a 2>&1 | head -120
  } > "$ROOT/environment.txt"
}

# point <dir> <shards> <speed> <extra helm args> key=value...: one fresh deployment, one replay
point() {
  local dir=$1 shards=$2 speed=$3 extra=$4; shift 4
  rm -rf "$dir"; mkdir -p "$dir"
  SHARDS=$shards
  local minutes
  minutes=$(python3 -c "print(min(30.0, $speed * $PACED_SECONDS / 60.0))")
  # A deployment that does not come up is retried once from scratch (Kafka included): in the
  # first EKS run one timed out and the same deployment came up in 21 s later on.
  if ! SHARDS=$shards HELM_ARGS="$BASE_HELM_ARGS $extra" deploy/k8s/deploy.sh soft-reset > "$dir/deploy.log" 2>&1; then
    mv "$dir/deploy.log" "$dir/deploy-failed.log"
    echo "    deploy failed (see $dir/deploy-failed.log); retrying from a full reset"
    if ! SHARDS=$shards HELM_ARGS="$BASE_HELM_ARGS $extra" deploy/k8s/deploy.sh reset > "$dir/deploy.log" 2>&1; then
      echo "deploy failed again (see $dir/deploy.log)"; return 1
    fi
  fi
  [ -f "$ROOT/environment.txt" ] || environment
  "$REPLAYER" replay --itch "$ITCH" --symbols "$SYMBOLS" --gateway "$GATEWAYS" \
    --minutes "$minutes" --speed "$speed" --out "$dir" > "$dir/replay.log" 2>&1
  sleep 3 # let the last reports land in the stage histograms
  curl -s --max-time 5 "$(gateway_metrics 0)/stages" > "$dir/stages-0.json"
  curl -s --max-time 5 "$(gateway_metrics 1)/stages" > "$dir/stages-1.json"
  for s in $(seq 0 $((shards - 1))); do for n in 0 1; do curl -s --max-time 2 "$(engine_addr "$s" "$n")/status"; echo; done; done \
    > "$dir/engines.jsonl"
  python3 bench/k8s_point.py "$dir" shards="$shards" speed="$speed" minutes="$minutes" "$@" | tee -a "$ROOT/points.jsonl"
  rm -f "$dir/sent.csv.gz"; gzip -f "$dir"/*.csv 2>/dev/null || true
}

over_limit() { # the last point's p99 above the limit, or orders unanswered
  python3 - "$ROOT/points.jsonl" "$P99_LIMIT_MS" <<'PY'
import json, sys
p = json.loads(open(sys.argv[1]).read().splitlines()[-1])
sys.exit(0 if (p.get("noResponse") or 0) > 0 or (p.get("p99Ms") or 1e18) > float(sys.argv[2]) else 1)
PY
}

status=0 # non-zero if any point failed to deploy or any chaos run failed
case "$MODE" in
  sweep)
    for pipe in ${PIPELINE:-false}; do
      for shards in ${2:-1 2 4 8}; do
        for speed in ${3:-1 2 4 8 16 32}; do
          echo "--- $shards shards, ${speed}x, pipelined commits: $pipe"
          point "$ROOT/p$pipe-s$shards-x$speed" "$shards" "$speed" "--set engine.pipelineCommits=$pipe" \
            mode=sweep pipelineCommits="$pipe" || { status=1; break; }
          if over_limit; then echo "    p99 over ${P99_LIMIT_MS} ms or orders unanswered: next shard count"; break; fi
        done
      done
    done
    ;;
  batch)
    shards=${SHARDS:-4}
    for cap in ${2:-16 128 1024}; do
      echo "--- batch cap $cap, $shards shards, ${3:-4}x"
      point "$ROOT/cap$cap" "$shards" "${3:-4}" "--set engine.batchMaxRecords=$cap" mode=batch batchCap="$cap" || status=1
    done
    ;;
  failover)
    for lease in ${2:-2000 5000 10000}; do
      for scenario in 1 10; do
        echo "--- lease $lease ms, scenario $scenario"
        LEASE_MS=$lease RESET_MODE=soft-reset RESULTS_ROOT="$ROOT/lease-$lease" \
          HELM_ARGS="$BASE_HELM_ARGS --set engine.leaseTtlMs=$lease" chaos/run-k8s.sh "$scenario" "${3:-3}" || status=1
        cat "$ROOT/lease-$lease/chaos-k8s/$scenario/results.jsonl" >> "$ROOT/points.jsonl"
      done
    done
    ;;
  *) echo "unknown mode $MODE"; exit 2 ;;
esac
exit $status
