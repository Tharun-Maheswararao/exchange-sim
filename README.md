# Distributed Exchange Simulator

A small stock exchange built to be **provably correct under failure**. One day of real Nasdaq ITCH messages is replayed as client order flow, through two gateways with inline risk checks, into sharded, deterministic matching engines. Each shard runs a primary and a hot standby fenced by Kafka transactional producer epochs.

After every chaos test, a verifier proves:
- no order was lost,
- no fill was duplicated,
- every client received every report meant for it,
- the primary, the standby, an independently written golden model and a C++ ITCH feed handler all reach the same state hash.

The full design and the week-by-week workplan are in [`docs/plan.md`](docs/plan.md).

## Results at a glance

| | Result |
|---|---|
| Chaos runs passing the verifier | **348 of 348** across Docker Compose, kind and AWS EKS (12 fault scenarios, 10 runs each per suite on Compose) |
| Verified orders (Week 5 Compose suite alone) | 28.3 million orders and 3.0 million fills: 0 lost, 0 duplicated, 0 digest mismatches |
| Throughput on EKS | about **7,300 orders/s** with client-observed p99 of **84 ms** (2 shards), every order answered |
| Failover on EKS | lease TTL plus a few hundred ms: median **2.5 s** at a 2 s lease, 5.4 s at 5 s, 10.3 s at 10 s |
| Cold restart | 0.45 s from a snapshot |
| ITCH replay fidelity | 90% of Nasdaq's executed volume reproduced for 10 symbols at the open |
| Cost of an EKS run | about $7 (Terraform cluster created and destroyed by one GitHub Actions run) |

## Architecture

```mermaid
flowchart TB
    R["Replayer<br/>ITCH day as client orders"] -- "binary TCP" --> G["Gateways ×2<br/>sessions, resume, inline risk"]
    RS["Risk service<br/>limits, kill switch"] -- "limits (risk-limits topic)" --> G
    G -- "orders, partition = shard" --> ORD[("Kafka: orders")]
    RS -- "MassCancel, Halt, EndOfDay" --> ORD
    subgraph SH["each shard"]
        direction LR
        P["Engine primary"]
        S["Engine hot standby"]
    end
    ORD --> P
    ORD --> S
    P -- "one transaction:<br/>outputs + checkpoint + offset" --> OUT[("Kafka: exec-reports, md-updates<br/>read_committed")]
    OUT -. "checkpoints" .-> S
    OUT -. "exec reports" .-> G
    OUT -. "fills" .-> RS
    OUT --> MD["Market data service<br/>books, fills, ITCH-style feed"]
    MD -- "feed" --> C["C++ feed handler<br/>rebuilt books"]
```

Dotted lines carry committed output back to its readers. Not drawn: Postgres, which holds the engine leases, gateway account ownership and the risk and fills sinks, and the verifier, which checks every run afterwards against Kafka, Postgres, the client logs and the golden model.

**How an order flows:**
1. A client order goes through a gateway's inline risk check.
2. The gateway publishes it to the `orders` partition of its symbol's shard. That partition's offset is the order's official sequence number.
3. Each shard's primary and standby both consume the partition and run the same deterministic matching.
4. Only the primary publishes. In one Kafka transaction it writes the batch's exec reports and market data updates, a hash-chain checkpoint, and the input offset it consumed.
5. Gateways, the services and the standby read only committed records.
6. The standby checks every checkpoint against its own chain, and keeps the outputs the primary hasn't committed yet, ready to publish them if it takes over.

## Design decisions

- **The log is the sequencer.**
  - The `orders` partition offset orders all input to a shard, and the matching engine is a pure function of that input. Any node can replay the log and reach the same state.
  - This is what lets the standby, the golden model and the verifier check the primary.
- **Fencing by Kafka transactional epochs, a lease by the database clock.**
  - A Postgres lease, judged by the database's clock rather than the nodes' clocks, picks the primary.
  - Only the lease holder creates the transactional producer. Its `initTransactions()` bumps the epoch, so a paused or partitioned old primary (a zombie) can no longer commit anything.
  - Scenario 2 pauses a primary past its lease on purpose, and the verifier proves nothing it tried to write reached a client.
- **Outputs, checkpoint and consumed offset in one transaction.**
  - Consumers read committed records only, so a batch is visible completely or not at all.
  - A new primary resumes from the last committed offset. Nothing is lost or emitted twice.
- **An independent golden model.**
  - A second engine, written from the spec with flat lists and linear scans, shares no code with the real one.
  - Every chain checkpoint any primary committed is compared with it.
  - At the end of the day, book digests must match across the golden model, every engine node, and both books of a separate C++ feed handler that rebuilds them from the market data feed.
- **Exactly-once from the client's view.**
  - Duplicates are caught by per-session high-water marks, so the state is O(sessions × shards), not O(orders).
  - Clients resume from a per-shard offset vector, kept fresh by watermarks, on any gateway.
- **Risk inline, exposure counted at send time.**
  - Checks run in memory in the gateway, so latency measures the exchange, not an extra hop.
  - Exposure is added when an order is accepted, before Kafka sees it, so a burst cannot overshoot a limit.
  - One gateway owns an account at a time, through a Postgres lease.
- **Batching is the throughput knob.**
  - A Kafka transaction with `acks=all` costs tens of milliseconds, whatever its size, so the engine commits batches.
  - Small batches cannot keep up with the open (see the batch-size table below).
- **Static sharding.** A fixed symbol-to-shard table keeps routing trivial and deterministic. The cost is skew (see the known limits).
- **Ephemeral benchmark clusters.**
  - Each EKS run creates its own cluster with Terraform, runs everything from a load generator inside it, and destroys it in the same GitHub Actions run.
  - GitHub's OIDC token replaces static AWS keys, and a nightly sweeper removes anything left behind.

## Risk overshoot bound

In steady state, overshoot is **zero**, because every accepted order counts against the limits before the next check.

The only window is an account handover between gateways:
1. The old gateway stops accepting orders once it can no longer renew ownership.
2. The new gateway takes over only after the old ownership row has expired.
3. It rebuilds the account from the risk service's snapshot plus the `exec-reports` log.

Orders the old gateway accepted in its last moments may not reach the engine's output until after that rebuild. The new owner cannot count them yet. There are at most `maxOpenOrders` of them, each within `maxNotional`. So the overshoot is bounded by **max open orders × max order notional** for that account. The window closes as soon as those orders' acks appear in `exec-reports`, where the new owner counts them.

## Known limits

- **Postgres is needed to keep trading.**
  - Leases and account ownership live in Postgres. If it goes away, primaries cannot renew and gateways drop accounts they cannot confirm owning, so trading halts safely: nothing is lost, and everything resumes when Postgres returns.
  - A 30 s outage halts trading for about 35 s (scenario 12). A production version would need a replicated database, or Kafka- or Kubernetes-based leases.
- **Static sharding and skew.**
  - A few symbols carry most of the open's activity. On EKS one shard received 74% of the events with 2 shards, 63% with 4 and 51% with 8.
  - So throughput tops out near 7,300 orders/s whatever the shard count, and a hot symbol can never be split.
  - Changing the shard count means a new run with new topics.
- **Latency is set by Kafka transactions.**
  - Client-observed p50 is 60–170 ms, because orders wait for the batch commit.
  - The plan expected milliseconds. The measured cost is about 25–45 ms per transaction on EKS, with the rest spent queueing at the open.
  - Pipelined commits (matching the next batch while the last one commits) passed every chaos check but did not give a consistent gain on EKS.
- **Failover time is the lease TTL.** A shorter lease fails over faster but risks needless failovers during long pauses. Long EndOfDay transactions already renew the lease as they go for this reason.
- **One availability zone on EKS.** This avoids cross-zone transfer charges and latency, but a zone outage takes the exchange down.
- **Replay fidelity.** Replaying ITCH as client orders reproduces 90% of the real executed volume. 0.64% of events are cancels for orders already gone here.

## Status

| Milestone | State |
|---|---|
| Week 0: specs, repo, CI, Compose skeleton | Done |
| Week 1: matching engine, golden model, hash chain, digests, snapshots | Done |
| Week 2: protocol, gateway, Kafka engine node, replayer, end-to-end ITCH run | Done |
| Week 3: hot standby, Postgres lease, Kafka fencing, promotion protocol, resend, verifier, chaos harness | Done; 30/30 chaos runs pass |
| Week 4: snapshots, Postgres sinks, risk library and service, market data, account ownership, all 12 chaos scenarios | Done; 120/120 chaos runs pass, 92 tests |
| Week 5: C++ feed handler (check 7), Grafana, latency breakdown, local benchmarks, Helm and kind | Done; 120/120 chaos runs on Compose and 14/14 on kind, all with check 7; 97 tests + 17 C++ checks |
| Week 6: AWS benchmark and final write-up | Done; EKS benchmark measured, 26/26 chaos runs and 18/18 failover runs on EKS; pipelined commits 20/20 on Compose; about $7 per run |

## AWS EKS results (Week 6)

Two GitHub Actions runs on a dedicated EKS cluster in one availability zone:
- 3 × m7i.xlarge for Kafka,
- 4 × c7i.2xlarge for the engines (a shard's primary and standby never share a node),
- 2 × c7i.xlarge for gateways and services,
- 1 × c7i.2xlarge for the load generator.

The load is the 40 most active symbols from the open, replayed open loop from inside the cluster, with each point starting from empty topics and tables. Details and every point: [`bench/results/2026-12-07-eks/`](bench/results/2026-12-07-eks/README.md).

**Throughput and shard scaling:** the highest offered rate with p99 under 250 ms and every order answered.

| Shards | Serial commits | Pipelined commits |
|---|---|---|
| 1 | none (p99 258 ms at 5,624/s) | none (p99 260 ms at 5,624/s) |
| 2 | 7,316/s, p99 84 ms | 7,316/s, p99 131 ms |
| 4 | 7,316/s, p99 231 ms | 5,624/s, p99 209 ms |
| 8 | 5,624/s, p99 155 ms | 7,316/s, p99 168 ms |

At 11,613/s nothing stayed under the limit; the closest was 8 shards with pipelined commits, at p99 339 ms. The flat scaling is shard skew (see the known limits).

**Failover by lease TTL** (scenarios 1 and 10, 3 runs each, all passed, no order unanswered):

| Lease | SIGKILL the primary (median, range) | Lagging standby, then SIGKILL (median, range) |
|---|---|---|
| 2 s | 2.51 s (2.35–3.33) | 2.39 s (2.16–3.09) |
| 5 s | 5.35 s (5.04–5.72) | 5.60 s (5.15–7.33) |
| 10 s | 10.26 s (9.89–11.13) | 10.24 s (10.22–11.10) |

**Batch-size trade-off** at 11,613 orders/s on 2 shards:

| Batch cap | p50 | p99 | Events per transaction |
|---|---|---|---|
| 16 | 4–7 minutes (falls behind) | 5.7–7.6 minutes | 16 |
| 128 | 1.6 minutes (falls behind) | 3.3–3.8 minutes | about 120 |
| 1,024 | 126–130 ms | 2.03–2.30 s | about 320 |

**Chaos suite:** all 13 scenarios passed in both runs, with the 3 s lease. Primary failures (scenarios 1, 2, 3 and 10) failed over in 2.9–4.7 s, and the 30 s Postgres outage recovered in about 35 s.

## Chaos results (Week 5, Docker Compose)

Every run uses a fresh stack:
- 3 Kafka 4.2.1 brokers,
- 2 shards, each a primary plus a hot standby,
- two gateways,
- the risk service,
- the market data and query service,
- Postgres,
- the C++ feed handler, subscribed to the market data feed.

Each run replays one ITCH minute (233,833 orders; 261,915 for scenario 5). It injects one fault at a random time on a random shard, then runs the verifier. Details: [`bench/results/2026-11-30-week5-chaos/`](bench/results/2026-11-30-week5-chaos/README.md).

| # | Fault | Passed | Measured |
|---|---|---|---|
| 1 | SIGKILL the primary, restart it | 10/10 | failover median 3.7 s, max 6.2 s |
| 2 | Pause the primary past its lease (zombie) | 10/10 | failover median 3.3 s, max 6.0 s |
| 3 | Network partition of the primary | 10/10 | failover median 4.0 s, max 6.8 s |
| 4 | SIGKILL one Kafka broker | 10/10 | |
| 5 | Rolling restart of all three brokers | 10/10 | |
| 6 | SIGKILL a gateway | 10/10 | clients move to the other gateway; nothing lost or duplicated |
| 7 | SIGKILL the market data / fills service | 10/10 | fills sink exact; the C++ subscriber rebuilds from a snapshot and still matches |
| 8 | SIGKILL the standby, cold restart | 10/10 | snapshot restore median 0.37 s; full replay median 0.69 s |
| 9 | Slow market data subscriber | 10/10 | conflated, then disconnected; heap ≤ 89 MB |
| 10 | Lagging standby, then SIGKILL the primary | 10/10 | failover median 5.4 s, max 8.0 s |
| 11 | SIGKILL the risk service, then the kill switch | 10/10 | no double counting; 0 orders after MassCancel |
| 12 | Postgres down 30 s | 10/10 | safe halt, then full recovery |

Across 28.3 million verified orders and 3.0 million fills, the verifier found:
- 0 lost orders,
- 0 requests without exactly one response,
- 0 duplicate fills,
- 0 differences between the Postgres sinks (positions, fills) and Kafka,
- 0 mismatches between any committed checkpoint and the independent golden model (318,484 compared),
- every engine node ending on the golden model's final state,
- every client receiving exactly its reports,
- no aborted record ever reaching a client,
- **0 book digest mismatches (check 7):** for all 10 symbols in every run, the golden model, the primary's committed digest, all four engine nodes and both books of the C++ feed handler agreed.

**On Kubernetes:** the same scenarios ran once each on a single-node kind cluster with Strimzi, and 14 of 14 runs passed with every check ([`bench/results/2026-11-30-week5-kind/`](bench/results/2026-11-30-week5-kind/README.md)). The first round there failed for memory reasons: the node ran out and the kernel killed Kafka brokers. That round also exposed two bugs in the C++ feed handler. All of it is fixed, and the failed round is kept on record.

**Earlier rounds:** [Week 4](bench/results/2026-11-29-week4-chaos/README.md) also passed 120/120, without check 7. Getting there took three suite runs, and the first two each found a bug:
- **A Kafka 4.1.0 bug** ([KAFKA-19999](https://issues.apache.org/jira/browse/KAFKA-19999)): a transaction stuck in PREPARE after a coordinator failover stalled a shard. Fixed by moving to Kafka 4.2.1.
- **An EndOfDay transaction outlasting the lease:** EndOfDay is about 225k records in one transaction, and its commit caused a needless failover. Large transactions now renew the lease as they go.

Neither bug broke a safety check.

## Latency and recovery (Week 5)

Local benchmarks on the same laptop stack, one run per configuration ([`bench/results/2026-11-30-week5-local/`](bench/results/2026-11-30-week5-local/README.md)). Client-observed latency of the paced orders by engine batch cap, at real speed (1×, about 2,800 orders/s at the open) and 5×:

| Batch cap | p50 at 1× | p99 at 1× | p50 at 5× |
|---|---|---|---|
| 16 | 76.7 s (falls behind) | 141 s | 86.6 s |
| 128 | 10.1 s | 28.3 s | 33.3 s |
| 1024 | **181 ms** | 7.67 s | 13.5 s |
| 2048 | 551 ms | 8.00 s | 9.40 s |

The per-stage breakdown, taken from timestamps the gateway and engine put in Kafka headers, shows where the time goes. Matching and routing take milliseconds. Almost all the latency is orders waiting for the engine to poll them, because the engine loop is serial: it blocks on each transaction commit before polling again. Week 6 added pipelined commits, which overlap matching with the previous commit; on EKS they gave no consistent gain (above).

**Cold restart:** 0.45 s from a snapshot vs 0.61 s for a full replay of 228,105 events (about 370,000 events/s).

## End-to-end run (Week 2)

The ITCH day of 30 Dec 2019, 10 symbols (AAPL, AMD, TSLA, NIO, MSFT, MU, FB, AMZN, INTC, NVDA): the pre-market fast-forwarded, then 09:30–09:35 paced at real speed. It ran through the gateway, 3 Kafka brokers and 2 engine shards in Docker on a laptop. Full output: [`bench/results/2026-11-28-week2-replay-5min.txt`](bench/results/2026-11-28-week2-replay-5min.txt).

| Measure | Result |
|---|---|
| Orders sent | 368,456 (301,730 paced) |
| Orders without a response | 0 |
| Executed shares vs ITCH | 0.900 overall (0.86–0.97 per symbol) |
| Divergence events (cancel of an order already gone here) | 2,356 (0.64%) |
| Resume after reconnect (3 sessions, from offset 0) | Exact report counts replayed |
| Client-observed latency, paced orders | p50 109 ms, p90 412 ms, p99 2.9 s |

**Why latency is high:** every engine batch is a Kafka transaction with `acks=all`, and the burst at the open queues behind the transaction commits. One finding: Kafka's default 100 ms retry backoff, hit on almost every back-to-back transaction, capped each shard near 8 commits per second. Lowering it to 5 ms cut median latency about 4×. Week 5's stage breakdown (above) shows the rest is the serial poll–commit loop.

## What exists today

- **`engine-core`:** deterministic price-time matching engine with no dependencies.
  - LIMIT, MARKET (5% collar), IOC, cancel and cancel-replace with priority rules.
  - Self-trade prevention, halts, mass cancel, end of day.
  - Duplicate detection with per-session high-water marks.
  - XXH64 output hash chain, per-symbol and shard book digests.
  - Canonical, digest-verified snapshots.
- **`golden`:** reference engine written from the spec with flat lists and linear scans. It shares no matching logic with the real engine.
- **`protocol`:** binary wire codec for clients, Kafka record codecs, and symbol-to-shard mapping.
- **`engine-node`:** a primary and a hot standby per shard (plan section 5).
  - Every node boots as standby. A Postgres lease, judged by the database clock, picks the primary.
  - Only the lease holder creates the transactional producer, and `initTransactions()` fences any older one.
  - The primary commits each batch's outputs, a chain checkpoint and the consumed offset in one transaction.
  - The standby buffers outputs the primary hasn't published yet and compares every checkpoint with its own chain. On promotion it publishes the buffered outputs from the committed offset on.
  - A fenced or failed node steps down with its state intact.
  - `/status`, `/metrics` and `/digests` (its EndOfDay book digests) on each node.
- **`engine-node` snapshots:** standbys (or the primary, if no standby has) write canonical snapshots to a shared volume. A restarting node loads the newest one whose digest checks out, then replays the rest of the log.
- **`gateway`:** Netty TCP server; two run side by side.
  - Logon, heartbeats, resume vector and watermarks.
  - One FIFO path per session into an idempotent producer.
  - `Busy` instead of blocking when Kafka can't accept an order. Backpressure pauses reading from a client with too many unanswered orders.
  - Inline risk checks (`risk-lib`): quantity, notional, open orders, position, kill-switch block. Exposure is counted when an order is sent. Limits come from the compacted `risk-limits` topic.
  - Account ownership through a Postgres lease. A gateway taking over an account rebuilds its risk state from the risk service's snapshot plus a log catch-up. A gateway that can't confirm ownership drops the account.
  - Exec reports routed back to sessions from a read-committed consumer.
  - `/metrics`: sessions, owned accounts, outstanding orders, paused sessions, risk rejects, and per-stage latency histograms (HdrHistogram) from the `gw-ns`, `poll-ns` and `eng-ns` headers. `/stages` serves the same as JSON.
- **`risk-service`** (Spring Boot):
  - Positions and open orders written to Postgres exactly once, with Kafka offsets stored in the same transaction.
  - Account snapshots for gateway takeovers.
  - Kill switch (block, then `MassCancel` through the log), halt/resume, end of day.
- **`md-query-service`** (Spring Boot):
  - Fills sink, exactly once.
  - Order-level books rebuilt from `md-updates`, with snapshots in Postgres.
  - An ITCH-style TCP feed with snapshot on join, conflation, then disconnect for slow subscribers ([`spec/md-feed.md`](spec/md-feed.md)).
  - REST queries for fills and books.
- **`replayer`:**
  - ITCH 5.0 parser and the ITCH → order mapping.
  - Open-loop sender with sent, response and report logs.
  - Reconnect with the resume vector and resend of unanswered orders; `Busy` retries with new clOrdIds.
  - Symbol `scan`, and a `resume-check` that verifies the gateway's resume path.
- **`verifier`:** writes `EndOfDay`, then checks a run against the Kafka log, the client logs, both Postgres sinks, engine status, an independent golden replay and the C++ feed handler's digests (`chaos/README.md` lists the checks).
- **`integration/feed-handler`** (C++20, CMake): subscribes to the market data feed over TCP. It rebuilds every book in both of [itch_feed_handler](https://github.com/Tharun-Maheswararao/itch_feed_handler)'s books (the optimized FifoBook and its golden reference) and writes their per-symbol digests at EndOfDay. It includes a C++ port of XXH64 and of the spec's book digest, tested against the Java values.
- **Grafana** (Compose profile `dashboards`): a provisioned dashboard with order flow, stage latency, commit time, consumer lag, standby buffers, failovers, snapshots and backpressure, with promotions and step-downs marked.
- **Kubernetes:** a Helm chart (`deploy/helm/exchange-sim`) with Kafka run by Strimzi.
  - `deploy/kind` runs it on a local kind cluster.
  - `chaos/run-k8s.sh` runs the chaos scenarios on kind from the host, or on EKS from inside the cluster. It injects faults through a privileged chaos agent on each node.
  - `deploy/helm/exsim-tools` adds the in-cluster load generator (replayer, verifier, C++ feed handler), the chaos agent, and a tagged gp3 storage class.
- **EKS** (`deploy/eks`):
  - Terraform: a one-time bootstrap stack (state bucket, ECR, GitHub OIDC role, budget alert), and a per-run cluster stack with one node group each for Kafka, engines, gateways and the load generator.
  - `bench-eks.yml` creates the cluster, runs the benchmarks and the chaos suite from inside it, and always tears it down, recording a cost estimate.
  - A nightly workflow sweeps up anything a run left behind.
- **Pipelined commits** (`PIPELINE_COMMITS`, off by default): the engine commits batch N on a separate thread while it matches batch N+1, with still one producer and one transaction in flight.
- **`bench/`:** batch-size and speed sweeps, the cold-restart benchmark, and a summarizer. `k8s-bench.sh` runs the Kubernetes sweep (throughput and shard scaling, batch caps, failover per lease TTL), and `k8s_report.py` turns its results into tables.
- **`chaos/run.sh`:** randomized fault injection for all 12 scenarios, with a fresh stack per run.
- **Tests (97, plus 17 C++ checks):**
  - 36 spec scenarios on both engines.
  - Differential tests over more than a million random events.
  - Coverage, determinism and snapshot tests.
  - Codec round trips, gateway session, ordering, risk-reject and backpressure tests, ITCH parsing tests.
  - Risk book tests, snapshot store tests, market data book tests.
  - Engine-node batching and EndOfDay digest tests, plus the four promotion boundary tests (X = C−5, C−1, C, C+5).
  - Stage latency histogram tests.
  - C++: XXH64 and book digest vectors from Java, feed semantics, snapshot rebuild.

## Build and test

Requires JDK 21 or newer. The Gradle wrapper downloads Gradle itself.

```bash
./gradlew build
```

The C++ feed handler needs CMake and a C++20 compiler. CMake fetches itch_feed_handler at a pinned commit:

```bash
cmake -S integration/feed-handler -B build/feed-handler -DCMAKE_BUILD_TYPE=Release && cmake --build build/feed-handler && ctest --test-dir build/feed-handler
```

## Run the exchange and replay ITCH

Requires Docker and an ITCH 5.0 file (for example from Nasdaq's public samples).

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50 bench/replay-run.sh build/replay --symbols AAPL,MSFT,NVDA --minutes 1
```

This builds the services, starts a fresh stack (3 KRaft brokers, a primary and standby per shard, two gateways, the risk and market data services, Postgres), replays, and prints a summary. After it finishes, verify the run, check the resume path, then stop the stack:

```bash
verifier/build/install/verifier/bin/verifier end-of-day
```

```bash
verifier/build/install/verifier/bin/verifier check --replay build/replay
```

Chaos tests (see [`chaos/README.md`](chaos/README.md)):

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50 chaos/run.sh 2 10
```

Dashboards, on [localhost:3000](http://localhost:3000):

```bash
docker compose -f deploy/compose/docker-compose.yml --profile dashboards up -d grafana
```

The same exchange on a local Kubernetes cluster (see [`deploy/kind/README.md`](deploy/kind/README.md)):

```bash
deploy/kind/up.sh
```

The AWS benchmark (one-time setup in [`deploy/eks/README.md`](deploy/eks/README.md)):

```bash
gh workflow run bench-eks.yml
```

The resume check and shutdown:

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
engine-node/     engine process: primary/standby roles, lease, fencing, promotion, snapshots
risk-lib/        pre-trade risk checks and exposure accounting
gateway/         Netty order gateway with risk checks and account ownership
risk-service/    positions sink, limits, kill switch, halt/resume, end of day
md-query-service/ fills sink, book rebuild, ITCH-style feed, REST queries
replayer/        ITCH replayer, symbol scan, resume check
verifier/        post-run correctness checks and the end-of-day tool
integration/     C++ feed handler built on itch_feed_handler (check 7)
chaos/           fault-injection harness, on Compose and on Kubernetes (kind, EKS)
deploy/          Compose stack, Grafana, the Helm charts, kind, EKS (Terraform), the Dockerfiles
bench/           run, sweep and recovery scripts, and recorded results
docs/            project plan and workplan
```

## Specifications

- [`spec/matching.md`](spec/matching.md): validation order, output order, priority rules, scenario catalogue.
- [`spec/digest.md`](spec/digest.md): byte-level encodings, hash chain, digests, snapshot format, Kafka record values.
- [`spec/protocol.md`](spec/protocol.md): binary order entry protocol, resume and watermarks.
- [`spec/itch-mapping.md`](spec/itch-mapping.md): ITCH message → client order mapping, divergence baseline, symbol choice.
- [`spec/md-feed.md`](spec/md-feed.md): the market data feed: messages, snapshots, slow consumers, digest check.
