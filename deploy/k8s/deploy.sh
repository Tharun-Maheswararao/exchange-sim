#!/usr/bin/env bash
# Deploys (or redeploys) the exchange-sim chart and waits until every shard has a primary.
# Used by deploy/kind/up.sh from the host and by the harnesses inside the EKS cluster.
#
#   deploy/k8s/deploy.sh install      helm upgrade --install, then wait
#   deploy/k8s/deploy.sh reset        uninstall everything (Kafka included), delete the
#                                     volumes, install again: empty topics, tables, snapshots
#   deploy/k8s/deploy.sh soft-reset   the same, but keep the Kafka cluster running: only the
#                                     topics are deleted and recreated (benchmark steps)
#
# Environment: SHARDS (default 2), HELM_ARGS (extra helm arguments, e.g. "-f values-eks.yaml
# --set images.tag=abc"), NS (default exsim).
set -euo pipefail
cd "$(dirname "$0")/../.."
. deploy/k8s/lib.sh

# On failure, record why: which pods are not ready, and what Kubernetes says about them.
diagnose() {
  set +e
  echo "---- deploy failed; pods and recent events in $NS"
  "${K[@]}" get pods -o wide
  "${K[@]}" get events --sort-by=.lastTimestamp | tail -30
  for p in $("${K[@]}" get pods --no-headers | awk '{split($2, r, "/")} r[1] != r[2] || $3 != "Running" {print $1}'); do
    echo "---- $p"
    "${K[@]}" describe pod "$p" | sed -n '/^Conditions:/,$p' | tail -25
    "${K[@]}" logs "$p" --all-containers --tail=20 2>&1
  done
}
# An EXIT trap, not ERR: it also runs when set -e stops the script inside a function, and the
# readiness polls (curl in command substitutions) fail routinely without counting as failures.
trap 'rc=$?; [ "$rc" -eq 0 ] || diagnose; exit "$rc"' EXIT

CHART=deploy/helm/exchange-sim
TOPICS=(orders exec-reports md-updates risk-limits)
read -r -a EXTRA <<<"${HELM_ARGS:-}"

log() { echo "[$(date +%H:%M:%S)] $*"; }

# KafkaTopics carry the topic operator's finalizer, and the operator goes away with the
# Kafka resource, so they can be left terminating. Helm would adopt such a leftover (same
# name and release) instead of creating a new one, and the next deployment's operator would
# then finish deleting it. So clear the finalizers (the operator puts them back while it is
# still running) until every listed resource is really gone.
wait_gone() { # wait_gone <kubectl get kinds> <seconds>
  local left t
  for _ in $(seq 1 "$2"); do
    left=$("${K[@]}" get "$1" -o name 2>/dev/null || true)
    [ -z "$left" ] && return 0
    for t in $(echo "$left" | grep '^kafkatopic' || true); do
      "${K[@]}" patch "$t" --type=merge -p '{"metadata":{"finalizers":null}}' > /dev/null 2>&1 || true
    done
    sleep 1
  done
  echo "still terminating:"; echo "$left"; return 1
}

full_reset() {
  log "uninstalling"
  # Topics first, while the topic operator is still running to remove its finalizers;
  # otherwise helm's --wait sits out its whole timeout on topics that cannot go.
  "${K[@]}" delete kafkatopic --all --wait=false > /dev/null 2>&1 || true
  "${K[@]}" wait --for=delete kafkatopic --all --timeout=60s > /dev/null 2>&1 || true
  helm uninstall exsim -n "$NS" --wait --timeout 180s > /dev/null 2>&1 || true
  wait_gone kafkatopic,kafka,pods 180
  "${K[@]}" delete pvc --all --wait=true
}

# Everything but the Kafka brokers: workloads to zero, topics deleted through the topic
# operator (which stays up, so the Kafka topics really go), volumes deleted. The next
# helm upgrade puts the replica counts back and recreates the topics.
soft_reset() {
  log "soft reset (Kafka stays up)"
  for s in $("${K[@]}" get statefulset -o name | grep -v kafka || true); do "${K[@]}" scale "$s" --replicas=0 > /dev/null; done
  for d in risk-service md-query-service; do "${K[@]}" scale "deployment/$d" --replicas=0 > /dev/null 2>&1 || true; done
  "${K[@]}" delete kafkatopic "${TOPICS[@]}" --ignore-not-found --wait=false > /dev/null
  "${K[@]}" wait --for=delete pod -l 'app in (engine,gateway,postgres,risk-service,md-query-service)' --timeout=120s > /dev/null 2>&1 || true
  # The operator is running, so let it delete the Kafka topics; force only if it is stuck.
  "${K[@]}" wait --for=delete kafkatopic --all --timeout=120s > /dev/null 2>&1 || wait_gone kafkatopic 60
  "${K[@]}" get pvc -o name | grep -v 'data-.*-combined-' | xargs -r "${K[@]}" delete --wait=true > /dev/null
  # Kafka deletes topics asynchronously; recreating one too soon fails until it is gone.
  for _ in $(seq 1 60); do
    left=$("${K[@]}" exec "$(kafka_pod)" -c kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server exsim-kafka-bootstrap:9092 --list 2>/dev/null \
      | grep -cxE "$(IFS='|'; echo "${TOPICS[*]}")" || true)
    [ "$left" = 0 ] && break
    sleep 2
  done
}
kafka_pod() { "${K[@]}" get pod -l strimzi.io/name=exsim-kafka -o jsonpath='{.items[0].metadata.name}'; }

case "${1:-install}" in
  install) ;;
  reset) full_reset ;;
  soft-reset)
    if "${K[@]}" get kafka exsim > /dev/null 2>&1; then soft_reset; else full_reset; fi
    ;;
  *) echo "usage: deploy.sh install|reset|soft-reset"; exit 2 ;;
esac

log "installing ($SHARDS shards)"
# In the cluster the namespace exists already, and the loadgen pod may not create namespaces.
CREATE_NS=$(in_cluster || echo --create-namespace)
helm upgrade --install exsim "$CHART" -n "$NS" $CREATE_NS --set shards="$SHARDS" ${EXTRA[@]+"${EXTRA[@]}"} > /dev/null
log "waiting for Kafka"
"${K[@]}" wait kafka/exsim --for=condition=Ready --timeout=900s > /dev/null
for t in "${TOPICS[@]}"; do
  for _ in $(seq 1 60); do "${K[@]}" get "kafkatopic/$t" > /dev/null 2>&1 && break; sleep 1; done
  "${K[@]}" wait "kafkatopic/$t" --for=condition=Ready --timeout=300s > /dev/null
done
log "waiting for the exchange"
"${K[@]}" rollout status statefulset/postgres --timeout=300s > /dev/null
for s in $(seq 0 $((SHARDS - 1))); do "${K[@]}" rollout status "statefulset/engine-$s" --timeout=600s > /dev/null; done
"${K[@]}" rollout status statefulset/gateway --timeout=600s > /dev/null
for d in risk-service md-query-service; do "${K[@]}" rollout status "deployment/$d" --timeout=600s > /dev/null; done
log "waiting for a primary on every shard"
for _ in $(seq 1 120); do
  [ "$(primaries_up)" -ge "$SHARDS" ] && break
  sleep 1
done
if [ "$(primaries_up)" -lt "$SHARDS" ]; then echo "not every shard has a primary"; exit 1; fi
log "ready"
