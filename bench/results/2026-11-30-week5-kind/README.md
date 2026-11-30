# Week 5 chaos results on Kubernetes (kind, 30 Nov 2026)

**Setup:**
- **Cluster:** one kind node (Kubernetes 1.37) inside Docker Desktop's VM on a laptop: 10 CPUs and 7.65 GB of memory, shared by everything below.
- **Deployment:** the Helm chart in `deploy/helm/exchange-sim`:
  - Strimzi 1.3.1 running Kafka 4.2.1 in KRaft mode: 3 combined broker/controller nodes, RF 3, min ISR 2,
  - 2 shards, each a StatefulSet of two engine pods (primary and hot standby) with one snapshot volume per pod,
  - two gateway pods,
  - the risk service and the market data service,
  - Postgres.
- **Heaps:** smaller than Compose to fit the VM (`deploy/kind/README.md`).
- **Lease and batching:** the same as Compose: 3 s lease TTL, batch cap 2,048.
- **Each run:**
  1. Redeploys the chart from empty topics, tables and volumes.
  2. Replays the same ITCH load as the Compose suite.
  3. Injects one fault, the Kubernetes way: SIGKILL or SIGSTOP the pod's process from the node, iptables DROP inside the pod's network namespace, delete the broker pods in turn, or scale Postgres to zero (`chaos/run-k8s.sh`).
  4. Sends EndOfDay, then runs the verifier with all checks, including check 7 (the four-way book digest, with the C++ feed handler reading the feed through a NodePort).
- **Repetitions:** one run per scenario (two for scenario 2, one for each variant). Plan section 19 allows fewer repetitions on kind, and the 10-run suite is on Compose.

## Summary

**14 of 14 runs passed, with every check green, check 7 included.**

| # | Fault | Result | Failover |
|---|---|---|---|
| baseline | None | pass | — |
| 1 | SIGKILL the primary (the kubelet restarts it in place) | pass | 8.03 s |
| 2 | Open-transaction hook in the primary for 9 s | pass | 3.13 s |
| 2 | SIGSTOP the primary for 9 s | pass | 6.26 s |
| 3 | Network partition of the primary (3× lease) | pass | 6.53 s |
| 4 | SIGKILL one broker | pass | — |
| 5 | Delete each broker pod in turn | pass | — |
| 6 | SIGKILL a gateway | pass | — |
| 7 | SIGKILL the market data / fills service | pass | — |
| 8 | SIGKILL the standby, cold restart | pass | recovery 0.97 s (snapshot at offset 50,062) |
| 9 | Slow market data subscriber | pass (1 conflation, then disconnected; service heap peaked at 92 MB) | — |
| 10 | Lagging standby (stopped 30 s), then SIGKILL the primary | pass | 7.46 s |
| 11 | SIGKILL the risk service, then the kill switch | pass | — |
| 12 | Postgres scaled to zero for 30 s | pass | 34.1 s |

Failover times are single runs, and the VM was running close to full memory, so they are slower and noisier than on Compose (Week 4 medians: 3.4–3.8 s for scenarios 1–3). As on Compose, most of the time is waiting for the 3 s lease to expire. Scenario 12 is bounded by the 30 s outage.

## The first round, before the fixes

`round1-before-fixes.jsonl` keeps the first full round: 6 of 12 recorded runs passed, and 2 runs never started. Every failure had a cause outside the exchange's logic:

- **Out of memory (scenarios 2, 4, 5, 6):** the node's kernel OOM killer kept killing Kafka brokers under load. They had no memory request, so they were BestEffort pods, the first ones it picks. Postgres and Kafka timeouts followed. In scenario 2 the gateways could not log clients back on, and in scenario 6 one shard's EndOfDay write was lost. Fix: smaller heaps for kind, and a memory request on every pod. The second round had no OOM kills.
- **Feed handler exit (scenario 8):** the C++ subscriber stopped once the feed had been quiet for 3 s after EndOfDay. Under memory pressure the EndOfDay cancels arrived later than that, so the books still held 73,805 orders. Fix: it now waits until the cancels have emptied both books, with a 20 s quiet period as the fallback.
- **Feed handler counters (scenario 7):** after the feed service restarted, the subscriber cleared one book but replaced the other, so their anomaly counters no longer matched. Fix: both books are recreated on a snapshot reset, with a new unit test.
- **Reset race (2 runs never started):** a KafkaTopic left terminating by the previous deployment was adopted by Helm, then deleted by the new topic operator. Fix: `up.sh reset` clears the finalizers until the old resources are really gone.

Two harness issues also surfaced. The verifier crashed on a half-written CSV line when the replayer died; it now skips truncated rows. And a failed EndOfDay write was silently ignored; it now fails loudly, and the output is kept in `end-of-day.log`. Except for the OOM kills, all of these would also have shown up on Compose, where check 7 had not yet run in the chaos suite.

## Files

- `scenario-<n>.jsonl`: the passing runs, one JSON line per run.
- `round1-before-fixes.jsonl`: the first round, kept unchanged.
