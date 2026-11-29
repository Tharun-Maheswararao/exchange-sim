# Distributed Exchange Simulator

A small stock exchange built to be **provably correct under failure**. One day of real Nasdaq ITCH messages is replayed as client order flow, through a gateway with inline risk checks, into sharded, deterministic matching engines. Each shard runs a primary and a hot standby fenced by Kafka transactional producer epochs.

After every chaos test, a verifier proves:
- no order was lost,
- no fill was duplicated,
- every client received every report meant for it,
- the primary, the standby, an independently written golden model and a C++ ITCH feed handler all reach the same state hash.

The full design and the week-by-week workplan are in [`docs/plan.md`](docs/plan.md).

## Status

| Milestone | State |
|---|---|
| Week 0: specs, repo, CI, Compose skeleton | Done |
| Week 1: matching engine, golden model, hash chain, digests, snapshots | Done |
| Week 2: protocol, gateway, Kafka engine node, replayer, end-to-end ITCH run | Done; 69 tests passing |
| Week 3: hot standby, fencing, failover, duplicate-safe resend, verifier | Next |

## Latest end-to-end run (Week 2)

The ITCH day of 30 Dec 2019, 10 symbols (AAPL, AMD, TSLA, NIO, MSFT, MU, FB, AMZN, INTC, NVDA): the pre-market fast-forwarded, then 09:30–09:35 paced at real speed. It ran through the gateway, 3 Kafka brokers and 2 engine shards in Docker on a laptop. Full output: [`bench/results/2026-11-28-week2-replay-5min.txt`](bench/results/2026-11-28-week2-replay-5min.txt).

| Measure | Result |
|---|---|
| Orders sent | 368,456 (301,730 paced) |
| Orders without a response | 0 |
| Executed shares vs ITCH | 0.900 overall (0.86–0.97 per symbol) |
| Divergence events (cancel of an order already gone here) | 2,356 (0.64%) |
| Resume after reconnect (3 sessions, from offset 0) | Exact report counts replayed |
| Client-observed latency, paced orders | p50 109 ms, p90 412 ms, p99 2.9 s |

**Why latency is high:** every engine batch is a Kafka transaction with `acks=all`, and the burst at the open queues behind the transaction commits. One finding: Kafka's default 100 ms retry backoff, hit on almost every back-to-back transaction, capped each shard near 8 commits per second. Lowering it to 5 ms cut median latency about 4×. Breaking latency down by stage and tuning it are Week 5–6 work.

## What exists today

- **`engine-core`:** deterministic price-time matching engine with no dependencies.
  - LIMIT, MARKET (5% collar), IOC, cancel and cancel-replace with priority rules.
  - Self-trade prevention, halts, mass cancel, end of day.
  - Duplicate detection with per-session high-water marks.
  - XXH64 output hash chain, per-symbol and shard book digests.
  - Canonical, digest-verified snapshots.
- **`golden`:** reference engine written from the spec with flat lists and linear scans. It shares no matching logic with the real engine.
- **`protocol`:** binary wire codec for clients, Kafka record codecs, and symbol-to-shard mapping.
- **`engine-node`:** one process per shard, consuming its `orders` partition. Each batch's outputs, a chain checkpoint and the consumed offset are committed in one Kafka transaction. After a restart it rebuilds state from the log and publishes nothing twice. (Primary only; the standby arrives in Week 3.)
- **`gateway`:** Netty TCP server.
  - Logon, heartbeats, resume vector and watermarks.
  - One FIFO path per session into an idempotent producer.
  - `Busy` instead of blocking when Kafka can't accept an order.
  - Exec reports routed back to sessions from a read-committed consumer.
- **`replayer`:**
  - ITCH 5.0 parser and the ITCH → order mapping.
  - Open-loop sender with sent and response logs.
  - Symbol `scan`, and a `resume-check` that verifies the gateway's resume path.
- **Tests (69):**
  - 36 spec scenarios on both engines.
  - Differential tests over more than a million random events.
  - Coverage, determinism and snapshot tests.
  - Codec round trips, gateway session and ordering tests, engine-node batching tests, ITCH parsing tests.

## Build and test

Requires JDK 21 or newer. The Gradle wrapper downloads Gradle itself.

```bash
./gradlew build
```

## Run the exchange and replay ITCH

Requires Docker and an ITCH 5.0 file (for example from Nasdaq's public samples).

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50 bench/replay-run.sh build/replay --symbols AAPL,MSFT,NVDA --minutes 1
```

This builds the services, starts a fresh stack (3 KRaft brokers, 2 engine shards, gateway), replays, and prints a summary. After it finishes, check the resume path, then stop the stack:

```bash
replayer/build/install/replayer/bin/replayer resume-check --session 1 --out build/replay
```

```bash
docker compose -f deploy/compose/docker-compose.yml down
```

## Layout

```
spec/            matching rules, encodings and digests, order entry protocol, ITCH mapping
engine-core/     book, matching, hash chain, digests, snapshots (no dependencies)
golden/          reference engine and the cross-engine test suites
protocol/        wire and Kafka codecs, shard mapping
engine-node/     Kafka-driven engine process (transactional primary)
gateway/         Netty order gateway
replayer/        ITCH replayer, symbol scan, resume check
deploy/          Compose stack and the service Dockerfile
bench/           run script and recorded results
docs/            project plan and workplan
```

## Specifications

- [`spec/matching.md`](spec/matching.md): validation order, output order, priority rules, scenario catalogue.
- [`spec/digest.md`](spec/digest.md): byte-level encodings, hash chain, digests, snapshot format, Kafka record values.
- [`spec/protocol.md`](spec/protocol.md): binary order entry protocol, resume and watermarks.
- [`spec/itch-mapping.md`](spec/itch-mapping.md): ITCH message → client order mapping, divergence baseline, symbol choice.
