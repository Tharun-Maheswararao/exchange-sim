#!/usr/bin/env bash
# After `terraform apply` (deploy/eks/terraform/cluster): kubeconfig, the Strimzi operator
# and the exsim-tools chart (load generator, chaos agent, tagged gp3 storage class). The
# exchange itself is deployed later, from the loadgen pod, by each benchmark step.
#
# Environment: CLUSTER, AWS_REGION, RUN_ID, ECR_REGISTRY, IMAGE_TAG, ITCH_S3_URI.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${CLUSTER:?}" "${AWS_REGION:?}" "${RUN_ID:?}" "${ECR_REGISTRY:?}" "${IMAGE_TAG:?}" "${ITCH_S3_URI:?}"
STRIMZI_VERSION=${STRIMZI_VERSION:-1.3.1}

aws eks update-kubeconfig --region "$AWS_REGION" --name "$CLUSTER" > /dev/null
kubectl get nodes -L node.kubernetes.io/instance-type,exsim/role,eks.amazonaws.com/capacityType

helm upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version "$STRIMZI_VERSION" \
  -n strimzi --create-namespace --set watchAnyNamespace=true --set-json 'nodeSelector={"exsim/role":"edge"}' --wait

kubectl create namespace exsim --dry-run=client -o yaml | kubectl apply -f - > /dev/null
# The harness passes these to deploy/k8s/deploy.sh for every deployment of the exchange.
# The loadgen pod has its node (c7i.2xlarge, 16 GiB) to itself; the replayer runs ZGC, so its
# own pauses do not show up in the latency it measures.
HELM_ARGS="-f deploy/helm/exchange-sim/values-eks.yaml --set images.registry=$ECR_REGISTRY --set images.tag=$IMAGE_TAG"
# If the tools never become ready, show why before the teardown deletes the evidence.
diagnose() {
  echo "::group::exsim-tools did not become ready"
  kubectl get pods -A -o wide
  kubectl -n exsim-tools get pvc,events --sort-by=.lastTimestamp 2>&1 | tail -40
  kubectl -n exsim-tools describe pod loadgen-0 2>&1 | tail -60
  kubectl -n exsim-tools logs loadgen-0 -c fetch-itch --tail=40 2>&1 || true
  kubectl -n kube-system get pods -o wide -l 'app.kubernetes.io/name in (aws-ebs-csi-driver,eks-pod-identity-agent)' 2>&1
  kubectl get csinode -o custom-columns=NODE:.metadata.name,DRIVERS:.spec.drivers[*].name 2>&1
  echo "::endgroup::"
}
trap 'diagnose' ERR
helm upgrade --install exsim-tools deploy/helm/exsim-tools -n exsim-tools --create-namespace \
  --set image.registry="$ECR_REGISTRY" --set image.tag="$IMAGE_TAG" \
  --set storageClass.create=true --set storageClass.tags.project=exchange-sim --set-string storageClass.tags.run-id="$RUN_ID" \
  --set loadgen.itchS3Uri="$ITCH_S3_URI" \
  --set-json 'loadgen.nodeSelector={"exsim/role":"loadgen"}' \
  --set-json 'loadgen.tolerations=[{"key":"exsim/role","operator":"Equal","value":"loadgen","effect":"NoSchedule"}]' \
  --set-string loadgen.env.HELM_ARGS="$HELM_ARGS" --set-string loadgen.env.RUN_ID="$RUN_ID" --set-string loadgen.env.TARGET=eks \
  --set loadgen.resources.requests.cpu=6 --set loadgen.resources.requests.memory=12Gi \
  --set-string loadgen.env.REPLAYER_OPTS="-Xms4g -Xmx4g -XX:+UseZGC -XX:+AlwaysPreTouch" \
  --set-string loadgen.env.VERIFIER_OPTS="-Xmx6g" \
  --wait --timeout 15m
kubectl -n exsim-tools get pods -o wide
