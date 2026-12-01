#!/usr/bin/env bash
# Creates the kind cluster, installs Strimzi and deploys the exchange simulator.
#
#   deploy/kind/up.sh          create (or reuse) the cluster, build and load images, deploy
#   deploy/kind/up.sh images   rebuild the service images and load them into the cluster
#   deploy/kind/up.sh reset    redeploy from empty topics, tables and snapshots (same images)
#   deploy/kind/up.sh down     delete the cluster
#
# The deployment itself (and its waits) is deploy/k8s/deploy.sh, shared with EKS. `up` also
# installs deploy/helm/exsim-tools (the chaos agent that chaos/run-k8s.sh injects faults with).
#
# Requires kind, kubectl, helm and Docker. Stop the Compose stack first (same host ports).
set -euo pipefail
cd "$(dirname "$0")/../.."

CLUSTER=exsim
NS=exsim
STRIMZI_VERSION=${STRIMZI_VERSION:-1.3.1} # supports Kafka 4.2.x and 4.3.x
IMAGES=(exsim/engine-node:dev exsim/gateway:dev exsim/risk-service:dev exsim/md-query-service:dev exsim/loadgen:dev)
COMPOSE=(docker compose --progress quiet -f deploy/compose/docker-compose.yml)

build_images() {
  ./gradlew installDist -q --console=plain
  "${COMPOSE[@]}" build engine-0a gateway-a risk-service md-query-service
  docker build -q -f deploy/docker/loadgen.Dockerfile -t exsim/loadgen:dev . > /dev/null
  kind load docker-image "${IMAGES[@]}" --name "$CLUSTER"
}

# The chaos agent (and an idle loadgen pod), in their own namespace (deploy/helm/exsim-tools).
install_tools() {
  # The VM is nearly full with the exchange: cap the replayer's heap (the verifier, which
  # holds the logs in memory, runs after the replayer has exited), and request enough memory
  # that the loadgen pod is not the OOM killer's first pick.
  helm upgrade --install exsim-tools deploy/helm/exsim-tools -n exsim-tools --create-namespace \
    --set loadgen.resources.requests.cpu=100m --set loadgen.resources.requests.memory=1Gi \
    --set-string loadgen.env.REPLAYER_OPTS=-Xmx512m --set-string loadgen.env.VERIFIER_OPTS=-Xmx1536m --wait
}

case "${1:-up}" in
  down)
    kind delete cluster --name "$CLUSTER"
    exit 0
    ;;
  images)
    build_images
    kubectl -n exsim-tools rollout restart daemonset/chaos-agent statefulset/loadgen > /dev/null 2>&1 || true
    exit 0
    ;;
  reset)
    exec deploy/k8s/deploy.sh reset
    ;;
  up)
    "${COMPOSE[@]}" down -v --remove-orphans > /dev/null 2>&1 || true
    if ! kind get clusters | grep -qx "$CLUSTER"; then
      kind create cluster --config deploy/kind/cluster.yaml
    fi
    helm upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator \
      --version "$STRIMZI_VERSION" -n strimzi --create-namespace --set watchAnyNamespace=true --wait
    build_images
    kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - > /dev/null
    install_tools
    ;;
  *) echo "usage: up.sh [up|images|reset|down]"; exit 2 ;;
esac

deploy/k8s/deploy.sh install
kubectl get pods -n "$NS" -o wide
