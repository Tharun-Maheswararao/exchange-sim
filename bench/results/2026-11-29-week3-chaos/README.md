# Week 3 chaos results (29 Nov 2026)

**Setup:**
- **Stack:** Docker Compose on a laptop: 3 Kafka 4.1 brokers (KRaft, RF 3, min ISR 2), 2 shards × (primary + hot standby), gateway, and Postgres for leases.
- **Lease and batching:** 3 s lease TTL, renewed every second; engine batch cap 2,048.
- **Each run:** a fresh stack. The ITCH day of 30 Dec 2019 for 10 symbols (pre-market fast-forwarded, then 1 minute at real speed, 233,833 orders). One fault at a random time on a random shard, then EndOfDay and the verifier (`chaos/README.md`).

## Summary

| Scenario | Runs passed | Failover median | Min | Max | Orders without a response |
|---|---|---|---|---|---|
| 1: SIGKILL the primary, restart it | **10/10** | 3.43 s | 2.66 s | 4.53 s | 0 |
| 2: Pause the primary 9 s (zombie) | **10/10** | 3.57 s | 2.68 s | 3.65 s | 0 |
| 10: Lagging standby (paused 30 s), then SIGKILL the primary | **10/10** | 3.58 s | 3.07 s | 5.13 s | 0 |

**Failover time** runs from the fault to the end of the new primary's promotion. With a 3 s lease, most of it is waiting for the lease to expire (expiry is judged by the database's clock). Fencing the old producer and publishing the buffered outputs adds a few hundred milliseconds.

Across the 30 runs, the verifier checked 7.0 million orders. It found **0 lost orders, 0 requests without exactly one response, 0 duplicate fills, 0 hash mismatches** against the golden model (full checkpoint history and final state on every node, zombies and restarted nodes included), and **0 aborted records delivered to clients**.

## How the zombie was stopped (scenario 2)

| Run | Variant | Aborted records in the log | Delivered to clients | What stopped the zombie |
|---|---|---|---|---|
| 1 | Open-transaction hook | 2 | 0 | Kafka fencing |
| 2 | docker pause | 3 | 0 | Kafka fencing |
| 3 | Open-transaction hook | 40 | 0 | Kafka fencing |
| 4 | docker pause | 304 | 0 | Kafka fencing |
| 5 | Open-transaction hook | 5 | 0 | Kafka fencing |
| 6 | docker pause | 224 | 0 | Kafka fencing |
| 7 | Open-transaction hook | 9 | 0 | Kafka fencing |
| 8 | docker pause | 28 | 0 | Paused during its commit; the commit timed out on waking (its transaction had already been aborted by the new primary) |
| 9 | Open-transaction hook | 7 | 0 | Kafka fencing |
| 10 | docker pause | 0 | 0 | Paused between transactions; its lease renewal found another holder, so it stepped down before writing |

In every run the zombie rejoined as standby without reloading anything, and ended on the same final state as the golden model.

## Other runs

- **Baseline (no fault):** all checks pass (`baseline-verify.json`).
- **Gateway restart (preview of Week 4's scenario 6):** `docker restart` of the gateway 30 s into the replay.
  - All 32 sessions reconnected with their resume vectors (167 reconnects in total, some sessions more than once while the gateway was starting).
  - The clients resent 196 unanswered orders.
  - All checks pass, with 0 orders without a response (`gateway-restart-verify.json`).

## Files

`scenario-1.jsonl`, `scenario-2.jsonl` and `scenario-10.jsonl` hold one line per run: shard, victim node, variant, fault delay, failover time, unanswered orders, and the verifier result.
