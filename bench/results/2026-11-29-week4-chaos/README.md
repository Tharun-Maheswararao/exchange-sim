# Week 4 chaos results (29 Nov 2026)

**Setup:**
- **Stack:** Docker Compose on a laptop, all of it running for every run:
  - 3 Kafka 4.2.1 brokers (KRaft, RF 3, min ISR 2),
  - 2 shards, each a primary plus a hot standby,
  - two gateways,
  - the risk service (positions sink, limits, kill switch),
  - the market data and query service (fills sink, book rebuild, ITCH-style feed),
  - Postgres (leases, account ownership, sinks).
- **Lease and batching:** 3 s lease TTL, renewed every second; engine batch cap 2,048 events; large transactions renew the lease every 8,192 records.
- **Snapshots:** standbys snapshot every 30 s or 50,000 events to a shared volume.
- **Each run:**
  1. Starts a fresh stack.
  2. Replays the ITCH day of 30 Dec 2019 for 10 symbols: 32 sessions spread over both gateways, the pre-market fast-forwarded, then 1 minute at real speed (2 minutes for scenario 5). That's 233,833 orders, or 261,915 for scenario 5.
  3. Injects one fault at a random time on a random shard.
  4. Sends EndOfDay, then runs the verifier (`chaos/README.md`).

## Summary

**120 of 120 runs passed.**

| # | Fault | Passed | Failover median | Min | Max |
|---|---|---|---|---|---|
| 1 | SIGKILL the primary, restart it | **10/10** | 3.81 s | 2.29 s | 6.76 s |
| 2 | Pause the primary 9 s (hook / `docker pause`) | **10/10** | 3.37 s | 3.17 s | 7.45 s |
| 3 | Network partition of the primary (3× lease) | **10/10** | 3.75 s | 2.58 s | 7.24 s |
| 4 | SIGKILL one broker, restart after 15 s | **10/10** | — | | |
| 5 | Rolling restart of all three brokers | **10/10** | — | | |
| 6 | SIGKILL a gateway, restart after 5 s | **10/10** | — | | |
| 7 | SIGKILL the market data / fills service | **10/10** | — | | |
| 8 | SIGKILL the standby, cold restart | **10/10** | — | | |
| 9 | Slow market data subscriber | **10/10** | — | | |
| 10 | Lagging standby (paused 30 s), then SIGKILL the primary | **10/10** | 5.75 s | 2.72 s | 8.58 s |
| 11 | SIGKILL the risk service, then the kill switch | **10/10** | — | | |
| 12 | Postgres down 30 s | **10/10** | 33.4 s | 32.2 s | 36.2 s |

**Failover time:** from the fault to the end of the new primary's promotion. Most of it is waiting for the 3 s lease to expire, judged by the database's clock.
- **Scenario 10** is slower because the standby must first catch up on what it missed while paused.
- **Scenario 12** is bounded by the outage itself: nobody can take a lease until Postgres is back, then the shard resumes within about 3 s.

**Across the 120 runs, the verifier checked 28.3 million orders and 3.0 million fills.** It found:
- 0 lost orders,
- 0 requests without exactly one response,
- 0 orders left open after EndOfDay,
- 0 duplicate fills,
- 0 differences between either Postgres sink and Kafka,
- 0 mismatches against the golden model: 271,578 committed checkpoints compared, plus final chain and state digest on every node,
- 0 aborted records delivered to clients,
- 0 reports missing from, or delivered twice to, any client,
- 0 live divergences.

## Scenario details

### Snapshot recovery (scenario 8)

The killed standby restarted from its newest snapshot every time, then replayed the rest of the log.

| | Median | Min | Max |
|---|---|---|---|
| Restore + catch-up | 0.28 s | 0.13 s | 2.43 s |

It restored from offsets 23,534–75,817. The 2.43 s run restored from offset 50,112 while the paced replay was at full rate.

### Slow subscriber (scenario 9)

A subscriber that reads one frame every 5 ms was conflated once (its queue replaced by a fresh snapshot), then disconnected on the second overflow, in all 10 runs. The market data service's heap peaked at 70–90 MB. (The suite does not record the service's own book digest check; in a separate baseline trial, its rebuilt books matched the engine's EndOfDay digests for all 10 symbols.)

### Gateway failover (scenario 6)

When a gateway is killed, its 16 sessions move to the other gateway. Across the 10 runs:
- The surviving gateway took ownership of and rebuilt risk state for 160 accounts (from the risk service's snapshot plus a log catch-up).
- Clients resent 3,180 unanswered orders, up to 2,102 in one run.
- Resume plus resend lost nothing and duplicated nothing (checks 1, 2a, 9).

### Kill switch (scenario 11)

After the risk service restarted, positions in Postgres matched Kafka exactly (check 4a): there was no double counting. The kill switch then:
- blocked the account at both gateways,
- cancelled 707–4,475 resting orders through the log on both shards,
- rejected 73–4,250 of the account's new orders at the gateways.

None of the account's new orders reached the log after its MassCancel (check 11).

### Postgres outage (scenario 12)

With Postgres down:
- the primaries could not renew their leases and stopped publishing,
- the gateways dropped every account they could no longer confirm owning and disconnected those sessions.

After Postgres came back, leases and ownership were taken again, clients reconnected and resent, and every check passed.

### How the zombie was stopped (scenario 2)

| Run | Variant | Aborted records | Delivered to clients | What stopped it |
|---|---|---|---|---|
| 1 | Open-transaction hook | 2 | 0 | Kafka fencing |
| 2 | docker pause | 49 | 0 | Commit timed out on waking |
| 3 | Open-transaction hook | 8,194 | 0 | Lease check between chunks of a large transaction: it aborted its own transaction |
| 4 | docker pause | 462 | 0 | Lease renewal found another holder |
| 5 | Open-transaction hook | 36 | 0 | Kafka fencing |
| 6 | docker pause | 84 | 0 | Commit timed out on waking |
| 7 | Open-transaction hook | 16 | 0 | Kafka fencing |
| 8 | docker pause | 43 | 0 | Commit timed out on waking |
| 9 | Open-transaction hook | 17 | 0 | Kafka fencing |
| 10 | docker pause | 0 | 0 | Lease expired before its next publish |

## Bugs found by earlier suite runs

The suite was run three times. The first two runs each found a bug, which was fixed before the run reported above.

**1. Kafka 4.1.0: transaction stuck in PREPARE.** This caused 2 of the first 50 runs to fail (scenario 1 run 6 and scenario 5 run 8; `earlier-failures-kafka410.jsonl`).
- **Symptom:** after failover, the new primary's `initTransactions` timed out every 10 s for minutes, and the shard stalled.
- **Cause:** this matches [KAFKA-19999](https://issues.apache.org/jira/browse/KAFKA-19999). With transactions v2, a coordinator failover can leave a transaction in PREPARE_COMMIT or PREPARE_ABORT forever, so every later `InitProducerId` returns CONCURRENT_TRANSACTIONS. Kafka 4.2.0 fixes it.
- **Fix:** brokers and clients moved to 4.2.1. The engine also retries its startup committed-offset read instead of exiting. The harness now saves broker logs for every run and the coordinator's transaction state for failed runs.
- **Safety held:** the shard stalled, but there was no divergence and no duplicate output.

**2. EndOfDay transaction outlasting the lease.** This caused 3 of 69 runs to fail (in scenarios 5, 6 and 7; `earlier-failures-endofday-lease.jsonl`).
- **Symptom:** about 87k orders were still open when the verifier ran, failing checks 2b and 4a.
- **Cause:** EndOfDay is one input event that cancels every resting order. That's about 225k output records in a single transaction, which batching cannot split. Its commit took longer than the 3 s lease, so the standby took over and fenced it. That aborted the whole transaction, and the new primary committed it again a few seconds later. The verifier only waited for the engines to *apply* the last event, not to *commit* its output, so it raced the second commit.
- **Fix:** the publisher flushes and renews the lease every 8,192 records in a large transaction, and aborts if the lease is gone. The open-transaction hook still sits between the last send and the commit, so scenario 2 still exercises a paused zombie. The verifier now waits until every node reports the last event committed.
- **Safety held:** no aborted record reached a client, there were no duplicates, and every node ended on the golden state.

## Deviations from the plan

- **Scenario 3:** uses `docker network disconnect` rather than Toxiproxy (its image tag no longer exists). It's a real partition from Kafka and Postgres.
- **Snapshots:** live on a shared Docker volume rather than MinIO, which no longer publishes container images.
- **Accounts:** one account per session.

## Files

- `scenario-N.jsonl`: one line per run, with shard, victim, variant, fault delay, failover time, unanswered orders, scenario-specific fields (recovery time, snapshot offset, conflations, heap, killed account) and the verifier result.
- `earlier-failures-*.jsonl`: the failed runs from the two earlier suite runs.
