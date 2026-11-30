#!/usr/bin/env bash
# Creates the kind cluster, installs Strimzi and deploys the exchange simulator.
#
#   deploy/kind/up.sh          create (or reuse) the cluster, build and load images, deploy
#   deploy/kind/up.sh images   rebuild the service images and load them into the cluster
#   deploy/kind/up.sh reset    redeploy from empty topics, tables and snapshots (same images)
#   deploy/kind/up.sh down     delete the cluster
#
# Requires kind, kubectl, helm and Docker. Stop the Compose stack first (same host ports).
set -euo pipefail
cd "$(dirname "$0")/../.."

CLUSTER=exsim
NS=exsim
STRIMZI_VERSION=${STRIMZI_VERSION:-1.3.1} # supports Kafka 4.2.x and 4.3.x
IMAGES=(exsim/engine-node:dev exsim/gateway:dev exsim/risk-service:dev exsim/md-query-service:dev)
COMPOSE=(docker compose --progress quiet -f deploy/compose/docker-compose.yml)

build_images() {
  ./gradlew installDist -q --console=plain
  "${COMPOSE[@]}" build engine-0a gateway-a risk-service md-query-service
  kind load docker-image "${IMAGES[@]}" --name "$CLUSTER"
}

case "${1:-up}" in
  down)
    kind delete cluster --name "$CLUSTER"
    exit 0
    ;;
  images)
    build_images
    exit 0
    ;;
  reset)
    # KafkaTopics carry the topic operator's finalizer, and the operator goes away with the
    # Kafka resource, so they can be left terminating. Helm would adopt such a leftover
    # (same name and release) instead of creating a new one, and the next deployment's
    # operator would then finish deleting it. So clear the finalizers (the operator puts
    # them back while it is still running) until every resource is really gone.
    helm uninstall exsim -n "$NS" --wait --timeout 120s > /dev/null 2>&1 || true
    gone=false
    for _ in $(seq 1 120); do
      left=$(kubectl get kafkatopic,kafka,pods -n "$NS" -o name 2>/dev/null)
      if [ -z "$left" ]; then gone=true; break; fi
      for t in $(echo "$left" | grep '^kafkatopic'); do
        kubectl patch "$t" -n "$NS" --type=merge -p '{"metadata":{"finalizers":null}}' > /dev/null 2>&1 || true
      done
      sleep 1
    done
    if [ "$gone" != true ]; then echo "previous deployment still terminating:"; echo "$left"; exit 1; fi
    kubectl delete pvc --all -n "$NS" --wait=true
    ;;
  up)
    "${COMPOSE[@]}" down -v --remove-orphans > /dev/null 2>&1 || true
    if ! kind get clusters | grep -qx "$CLUSTER"; then
      kind create cluster --config deploy/kind/cluster.yaml
    fi
    helm upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator \
      --version "$STRIMZI_VERSION" -n strimzi --create-namespace --set watchAnyNamespace=true --wait
    build_images
    ;;
  *) echo "usage: up.sh [up|images|reset|down]"; exit 2 ;;
esac

helm upgrade --install exsim deploy/helm/exchange-sim -n "$NS" --create-namespace
echo "waiting for Kafka..."
kubectl wait kafka/exsim -n "$NS" --for=condition=Ready --timeout=900s
for t in orders exec-reports md-updates risk-limits; do
  for _ in $(seq 1 60); do kubectl get "kafkatopic/$t" -n "$NS" > /dev/null 2>&1 && break; sleep 1; done
  kubectl wait "kafkatopic/$t" -n "$NS" --for=condition=Ready --timeout=300s
done
echo "waiting for the exchange..."
kubectl rollout status statefulset/postgres -n "$NS" --timeout=300s
for s in engine-0 engine-1 gateway; do kubectl rollout status "statefulset/$s" -n "$NS" --timeout=600s; done
for d in risk-service md-query-service; do kubectl rollout status "deployment/$d" -n "$NS" --timeout=600s; done
echo "waiting for a primary on every shard..."
for _ in $(seq 1 120); do
  primaries=0
  for port in 9101 9102 9103 9104; do
    curl -s --max-time 1 "localhost:$port/status" | grep -q '"role":"PRIMARY"' && primaries=$((primaries + 1))
  done
  [ "$primaries" -ge 2 ] && break
  sleep 1
done
kubectl get pods -n "$NS" -o wide
