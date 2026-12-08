# Benchmarks and chaos on AWS EKS (7–8 Dec 2026)

Two runs of [`bench-eks.yml`](../../../.github/workflows/bench-eks.yml), merged:
- **47904361218:** the full run. Its failover step was lost when AWS reclaimed the spot load generator, and the 8-shard sweep with serial commits timed out while deploying.
- **47939341941:** a re-run of those two parts on an on-demand load generator. It also repeated the batch test and the chaos suite.

[`report.md`](report.md) has every table. To regenerate it:

```bash
python3 bench/k8s_report.py bench/results/2026-12-07-eks > bench/results/2026-12-07-eks/report.md
```

Every result line carries its run id.

## Setup

- **Cluster:** EKS 1.37 in us-east-1, with one managed node group per role, all in one availability zone and on-demand (spot for the load generator in the first run):

  | Role | Instances |
  |---|---|
  | Kafka | 3 × m7i.xlarge |
  | Engines | 4 × c7i.2xlarge |
  | Gateways, risk, market data, Postgres | 2 × c7i.xlarge |
  | Load generator | 1 × c7i.2xlarge |

- **Exchange:** the Helm chart with [`values-eks.yaml`](../../../deploy/helm/exchange-sim/values-eks.yaml). [`helm-values.txt`](helm-values.txt) lists every value.
  - **Kafka:** Strimzi 1.3.1 running Kafka 4.2.1, 3 brokers, RF 3, min ISR 2, gp3 volumes.
  - **Engines:** primary and hot standby per shard, never on the same node, 2 GB heap with ZGC.
  - **Defaults:** 3 s lease, batch cap 2,048 records.
- **Load:** the NASDAQ ITCH 5.0 day of 30 Dec 2019, cut to the 40 most active symbols from the open, replayed open loop from inside the cluster.
  - Each benchmark point paces for 60 s: at speed *n*, *n* minutes of ITCH time.
  - The offered rate is not linear in speed, because the first minute after the open is the busiest. It works out to 5,624 orders/s at 1×, 7,316/s at 2× and 11,613/s at 4×.
- **Each point and chaos run starts fresh:** empty topics, tables and snapshots.
- **Verifier:** every chaos run ends with the verifier and all its checks, including the four-way book digest with the C++ feed handler.

## Results

**Chaos: 26 of 26 runs passed,** that is, all 13 scenarios in both runs:
- SIGKILL, a stalled primary or a network partition fails over in 2.9–4.7 s with the 3 s lease.
- A 30 s Postgres outage halts trading until Postgres is back. That takes about 35 s, the outage plus reconnection.

**Failover tracks the lease TTL** (scenarios 1 and 10, 3 runs each, 18 of 18 passed). It takes the lease plus a few hundred milliseconds. Every order was answered, and every run verified clean.

| Lease | Median failover | Range |
|---|---|---|
| 2 s | 2.4–2.5 s | 2.16–3.33 s |
| 5 s | 5.4–5.6 s | 5.04–7.33 s |
| 10 s | 10.2–10.3 s | 9.89–11.13 s |

**Throughput: about 7,300 orders/s with p99 under 250 ms,** and every order answered.
- 2 shards: p99 84 ms.
- 8 shards with pipelined commits: p99 168 ms.
- 1 shard: never under the limit (p99 258 ms at 1×).
- At 11,613/s no configuration stayed under the limit. The closest was 8 shards with pipelined commits, at p99 339 ms.

**Why more shards barely help: shard skew.** Symbols are hashed to shards statically, and a few symbols carry most of the open's activity. One shard got about 74% of the events with 2 shards, 63% with 4 and 51% with 8. Throughput is bounded by that shard's commit loop, about 25–45 ms per Kafka transaction. More shards lower the p99 at 1×, from 258 ms on one shard to about 150 ms. They cannot split a hot symbol.

**Pipelined commits** (match the next batch while the last one commits, still one transaction in flight) did not give a consistent gain here. They help at 8 shards and hurt at 4.

**Batch cap at 11,613/s with 2 shards:**
- Caps of 16 and 128 records per transaction cannot keep up. Orders queue for minutes, and most were still unanswered when the replay ended.
- A cap of 1,024 keeps up: p50 126–130 ms, p99 2.0–2.3 s, about 320 events per transaction.
- So a Kafka transaction costs tens of milliseconds whatever its size, and the batch size sets the throughput ceiling.

## Cost

| Run | Estimate (instance-hours × list price) |
|---|---|
| 47904361218 | $6.72, about $0.40 low: the reclaimed spot instance was not counted ([`cost-47904361218.json`](cost-47904361218.json)) |
| 47939341941 | $7.00 ([`cost-47939341941.json`](cost-47939341941.json)) |

Both clusters were destroyed by the workflow, which checked that no volume tagged with the run id was left.

## Known gaps

- **Missing node list in the environment record:** the load generator's service account may not list nodes, so `kubectl get nodes` failed. The instance types above come from the Terraform configuration. Later runs can list them: the exsim-tools chart now grants that read-only permission.
- **Gaps in the sweep:**
  - 1 shard never got under the limit, so it has no "highest rate" row.
  - 4 shards with serial commits stopped at 4× (p99 515 ms).
