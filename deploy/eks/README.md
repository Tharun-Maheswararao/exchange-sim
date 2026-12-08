# Benchmarking on EKS

The benchmark and the chaos suite on a real AWS cluster, with a separate node group per role. A GitHub Actions workflow ([`bench-eks.yml`](../../.github/workflows/bench-eks.yml)) creates the cluster, runs everything from inside it, and tears it all down in the same run. It only runs when started by hand.

## What a run creates

**Terraform ([`terraform/cluster`](terraform/cluster), one state file per run):**
- a VPC with two public subnets and no NAT gateway,
- the EKS control plane (standard support only),
- four managed node groups, all in one availability zone:

  | Role | Instances | Runs |
  |---|---|---|
  | kafka | 3 × m7i.xlarge | one Kafka broker each (Strimzi, KRaft, RF 3) |
  | engine | 4 × c7i.2xlarge | up to 8 shards × 2 engine nodes, primary and standby on different nodes |
  | edge | 2 × c7i.xlarge | gateways, risk, market data, Postgres, the operators |
  | loadgen | 1 × c7i.2xlarge | replayer, verifier, C++ feed handler, the harness |

  Every group is on-demand. The load generator was on spot at first, but a reclaim restarts its pod in the middle of a step, and losing a step costs more than spot saves.

**Helm:**
- the [exsim-tools](../helm/exsim-tools) chart:
  - the loadgen pod,
  - a chaos agent on every node,
  - a gp3 storage class that tags its volumes with the run id,
- the exchange itself ([values-eks.yaml](../helm/exchange-sim/values-eks.yaml)), redeployed by the harness before every benchmark point and chaos run.

Everything carries the tags `project=exchange-sim` and `run-id=<GitHub run id>`.

**Cost:** about $3 an hour while the cluster is up. A full run of the defaults takes 5–6 hours, so about $15–20. The teardown records an estimate from instance-hours in `cost.json`, using [`prices.json`](prices.json), because Cost Explorer lags by a day.

**Why one availability zone:** Kafka replication and client traffic never cross zones, so there is no transfer charge and latency stays low. The cost is that a zone outage takes the whole exchange down. EKS still needs subnets in two zones for its control plane.

## One-time setup

**1. Bootstrap stack** ([`terraform/bootstrap`](terraform/bootstrap), local state). It creates:
- the S3 bucket for run state and the ITCH extract,
- the ECR repositories,
- the GitHub OIDC role,
- the $50 budget alert.

It costs cents a month while idle.

```bash
aws sso login
```

```bash
cd deploy/eks/terraform/bootstrap
cp terraform.tfvars.example terraform.tfvars   # then set budget_email; not committed
terraform init && terraform apply
```

If the account already has GitHub's OIDC provider, add `create_github_oidc_provider = false` to `terraform.tfvars`.

**2. The ITCH extract.** The load generator replays the 40 most active symbols up to 10:00. Filter them out of the full day (7.7 GB down to 142 MB, 51 MB gzipped) and upload:

```bash
replayer/build/install/replayer/bin/replayer filter --itch /path/to/12302019.NASDAQ_ITCH50 --until 10:00:00 \
  --symbols SVRA,AMD,TSLA,AAPL,NIO,MSFT,SPY,MU,FB,QQQ,SAVA,ROKU,AMZN,MIK,RAD,IWM,INTC,TQQQ,WVE,LK,NVDA,TVIX,NUGT,ONTX,CSCO,VXX,QCOM,BABA,SBUX,PYPL,XLK,IYR,BYND,TTD,XLE,AMAT,UVXY,DIS,SNAP,LYFT \
  --out build/itch/top40-1000.itch && gzip -k build/itch/top40-1000.itch
```

```bash
aws s3 cp build/itch/top40-1000.itch.gz "$(terraform -chdir=deploy/eks/terraform/bootstrap output -raw ITCH_S3_URI)"
```

The extract stays private in your bucket. The ITCH data is licensed separately and is not in this repository.

**3. Repository variables.** The workflow reads four outputs of the bootstrap stack:

```bash
cd deploy/eks/terraform/bootstrap
for v in AWS_ROLE_ARN AWS_REGION TF_STATE_BUCKET ITCH_S3_URI; do gh variable set "$v" --body "$(terraform output -raw $v)"; done
```

**4. Cost tags.** AWS only accepts a tag key for cost allocation once it has seen it on a resource, which takes up to a day. The next day:

```bash
terraform -chdir=deploy/eks/terraform/bootstrap apply -var activate_cost_tags=true
```

## Running

```bash
gh workflow run bench-eks.yml
```

You can also start it from the Actions tab, where the inputs pick which parts run: the sweep's shard counts and speeds, the batch caps, the lease TTLs and the chaos scenarios. To skip a part, pass `none`. An empty value does not skip it: GitHub replaces it with the default. For example, only the 8-shard sweep:

```bash
gh workflow run bench-eks.yml -f sweep_shards=8 -f sweep_pipeline=false -f batch_caps=none -f failover_leases=none -f chaos_scenarios=none
```

The jobs run in this order:

1. **up:** builds and pushes the images, runs `terraform apply`, installs Strimzi and exsim-tools.
2. **bench:** runs these from the loadgen pod (`bench/k8s-bench.sh`):
   - the throughput sweep, at each shard count, raising the replay speed until p99 passes 250 ms or an order goes unanswered,
   - the batch-size trade-off,
   - failover (scenarios 1 and 10) at leases of 2, 5 and 10 s.
3. **chaos:** one run of each scenario (`chaos/run-k8s.sh`, 2 shards, 3 s lease).
4. **down:** always runs, whatever failed before:
   1. records the cost estimate,
   2. uninstalls the Helm releases and deletes the volume claims,
   3. waits until no EBS volume tagged with the run id is left,
   4. runs `terraform destroy`,
   5. lists anything still tagged with the run id.

Each long step runs inside the loadgen pod (`in-pod.sh`) and is polled, so a dropped connection doesn't lose the run. The results are uploaded as workflow artifacts.

**Safety net:** [`sweep-eks.yml`](../../.github/workflows/sweep-eks.yml) runs every night. It does three things:
- destroys any `exsim-*` cluster older than 10 hours, using that run's own Terraform state,
- deletes unattached volumes and load balancers tagged `project=exchange-sim`,
- lists whatever is still tagged.

**Debugging from a laptop:** pass your own role as `-var 'admin_principal_arns=["arn:aws:iam::<account>:role/..."]'` to the cluster stack. Then `aws eks update-kubeconfig --name exsim-<run id>` works for you too.

## The same path on kind

`deploy/kind/up.sh` installs exsim-tools too, so the harness and benchmarks can be rehearsed locally before spending anything:
- **From the host:** `chaos/run-k8s.sh` injects faults through the chaos agent.
- **Inside the cluster:**
  1. Copy the ITCH extract into the loadgen pod:
     ```bash
     kubectl -n exsim-tools cp build/itch/top40-1000.itch loadgen-0:/data/itch/day.itch
     ```
  2. Run a step through the same `in-pod.sh` the workflow uses. The step needs to know which chart values apply, so set `HELM_ARGS` in its environment, as the EKS workflow does.
