# Chaos harness

`chaos/run.sh` runs randomized fault-injection tests against the full Compose stack:
- 3 Kafka brokers,
- a primary and a hot standby per shard,
- two gateways,
- the risk service,
- the market data and query service,
- Postgres (leases, ownership, sinks).

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50 chaos/run.sh <scenario> <runs> [paced-minutes]
```

`chaos/run-k8s.sh` runs the same scenarios on Kubernetes. It works in two places:
- on kind, from the host (see `deploy/kind/README.md`),
- on EKS, from the loadgen pod inside the cluster (see `deploy/eks/README.md`).

It injects faults through a chaos agent: a privileged pod on every node, in the host PID namespace. The agent finds a container's main process by its container ID, then either signals it or enters its network namespace to add iptables rules. Everything it needs comes from `deploy/k8s/lib.sh`.

## What one run does

0. Builds the services and the C++ feed handler (once per invocation). Set `FH_SOURCE_DIR` to build it against a local itch_feed_handler checkout.
1. Tears the stack down, removing volumes, and starts a fresh one. It waits for both gateways and a primary on every shard.
2. Starts the ITCH replay in the background: 10 symbols, 32 sessions spread over the two gateways, the pre-market fast-forwarded, then 1 minute paced at real speed (2 minutes for scenario 5).
3. Waits a random delay, picks a random shard, and injects the scenario's fault.
4. Measures failover time where it applies: from the fault to the end of the new primary's promotion (from the engine's `/status`).
5. Waits for the replay to finish, writes `EndOfDay` into every `orders` partition, and runs the verifier.
6. Appends one JSON line to `build/chaos/<scenario>/results.jsonl`. Logs are kept in `build/chaos/<scenario>/run-N/`: engines, services, the replay, and the brokers (gzipped). For a failed run, it also saves the transaction coordinator's state (`transactions.txt`).

## Scenarios (plan section 12.2)

| # | Fault | What it proves |
|---|---|---|
| 1 | SIGKILL the primary, restart it 1 s later | Failover. The restarted node boots as standby and doesn't fence the new primary |
| 2 | Pause the primary for 3× the lease: the open-transaction hook on odd runs, `docker pause` on even runs | The zombie can't commit on waking and its open transaction is aborted. It rejoins as standby with the same state |
| 3 | Disconnect the primary from the network (Kafka and Postgres) for 3× the lease | Losing the lease leads to clean fencing |
| 4 | SIGKILL one Kafka broker, restart it after 15 s | RF 3 / min ISR 2 keeps every write and transaction going |
| 5 | Rolling restart of all three brokers | Transactions and consumers survive broker churn |
| 6 | SIGKILL one gateway, restart it after 5 s | Its clients move to the other gateway, which takes account ownership and rebuilds risk state. Resume and resend lose nothing and duplicate nothing |
| 7 | SIGKILL the market data / fills service, restart it after 2 s | The offset-in-transaction sink stores every fill exactly once |
| 8 | SIGKILL the standby; it cold-restarts | Snapshot plus replay rebuilds identical state (recovery time recorded) |
| 9 | A market data subscriber that reads one frame every 5 ms | The slow subscriber is conflated, then disconnected; the service's memory stays flat |
| 10 | Pause the standby 30 s, unpause, then SIGKILL the primary | A lagging standby catches up, then promotes |
| 11 | SIGKILL the risk service, restart it, then use the kill switch on a random account | Positions aren't double counted after the restart. The kill switch blocks the account at both gateways and its MassCancel goes through the log |
| 12 | Stop Postgres for 30 s | Safe halt: primaries can't renew leases and gateways drop accounts they can't confirm owning. After recovery everything resumes and every check passes |

**Deviations from the plan:**
- Scenario 3 uses `docker network disconnect` rather than Toxiproxy. It's a real network partition with no extra moving parts.
- Snapshots live on a shared Docker volume rather than MinIO, which no longer publishes container images.

## Verifier checks

| Check | Meaning |
|---|---|
| 1 no lost orders | Every order the client sent is in `orders`, or was rejected at the gateway (`Busy`, `RiskRejected`) |
| 2a one response per request | Every client request in the log got exactly one direct response, at its own offset |
| 2b exactly one terminal state | Every accepted order is filled or cancelled exactly once (EndOfDay cancels the rest) |
| 3 no duplicate fills | Fill identity is unique in committed `exec-reports` |
| 4a positions sink = Kafka | The risk service's Postgres positions equal positions recomputed from Kafka fills, with no open orders left after EndOfDay |
| 4b fills sink = Kafka | The market data service's Postgres fills equal the Kafka fills: none missing, none extra |
| 5 full-history hash match | Every chain checkpoint any primary committed equals the golden model's chain at that offset |
| 6 final state | Every engine node ends on the golden model's chain value and state digest |
| 7 four-way book digest | At EndOfDay, every symbol's book digest is equal across the golden model, the primary's committed record, every engine node's own computation (`/digests`), and the C++ feed handler's two books rebuilt from the market data feed. The C++ books must also end empty after the EndOfDay cancels |
| 8 aborted writes stay hidden | Aborted records never reached any client (and, in hook runs, an aborted transaction is present) |
| 9 client view complete | Every session received exactly its committed reports: none missing, none unexpected, none twice |
| 10 no live divergence | No engine node saw a checkpoint that disagreed with its own chain |
| 11 kill switch (scenario 11) | After the account's MassCancel on every shard, none of its new orders reached the log |

For check 7, every run starts the C++ feed handler (`integration/feed-handler`) on the feed before the first order; it exits by itself after EndOfDay. Its output is saved as `feed-digests.json` in the run's folder.

## The in-process hook

```bash
docker exec <engine container> sh -c 'echo 9000 > /tmp/pause-before-commit'
```

The node deletes the file and sleeps 9,000 ms inside its next transaction, after sending and before committing.
