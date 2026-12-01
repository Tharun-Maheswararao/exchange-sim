#!/usr/bin/env bash
# Tears a run down in order (plan section 16), so nothing is left that Terraform does not
# know about: the Helm releases, then the volume claims (their EBS volumes are deleted by
# the CSI driver, which is still running), then a wait until no EBS volume tagged with the
# run id is left, then `terraform destroy`. Each step carries on when the one before failed.
#
# Environment: CLUSTER, AWS_REGION, RUN_ID; run from deploy/eks/terraform/cluster's parent
# with the backend already initialised (the workflow does this).
set -uo pipefail
cd "$(dirname "$0")"
: "${CLUSTER:?}" "${AWS_REGION:?}" "${RUN_ID:?}"

if aws eks update-kubeconfig --region "$AWS_REGION" --name "$CLUSTER" > /dev/null 2>&1; then
  helm uninstall exsim -n exsim --wait --timeout 5m || true
  kubectl -n exsim patch kafkatopic --all --type=merge -p '{"metadata":{"finalizers":null}}' > /dev/null 2>&1 || true
  helm uninstall exsim-tools -n exsim-tools --wait --timeout 5m || true
  kubectl delete pvc --all -n exsim --wait=true --timeout=5m || true
  kubectl delete pvc --all -n exsim-tools --wait=true --timeout=5m || true
  # No Service of type LoadBalancer is ever created, but check: a load balancer would
  # block the VPC's deletion and keep costing money.
  kubectl get svc -A -o jsonpath='{range .items[?(@.spec.type=="LoadBalancer")]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}'
  helm uninstall strimzi -n strimzi --wait --timeout 5m || true
fi

volumes() {
  aws ec2 describe-volumes --region "$AWS_REGION" --filters "Name=tag:run-id,Values=$RUN_ID" \
    "Name=tag:kubernetes.io/created-for/pvc/name,Values=*" --query 'Volumes[].VolumeId' --output text
}
for _ in $(seq 1 60); do
  left=$(volumes)
  [ -z "$left" ] && break
  echo "waiting for volumes to be deleted: $left"
  sleep 10
done
# Volumes the CSI driver did not delete (detached, so "available") are deleted here.
for v in $(aws ec2 describe-volumes --region "$AWS_REGION" --filters "Name=tag:run-id,Values=$RUN_ID" \
  "Name=status,Values=available" --query 'Volumes[].VolumeId' --output text); do
  echo "deleting leftover volume $v"; aws ec2 delete-volume --region "$AWS_REGION" --volume-id "$v" || true
done

cd terraform/cluster
for attempt in 1 2 3; do
  terraform destroy -auto-approve -input=false -var run_id="$RUN_ID" -var region="$AWS_REGION" \
    -var state_bucket="${TF_STATE_BUCKET:?}" && exit 0
  echo "terraform destroy failed (attempt $attempt)"; sleep 60
done
exit 1
