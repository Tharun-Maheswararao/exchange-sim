# Week 5 local benchmarks (30 Nov 2026)

**Setup:**
- **Machine:** a laptop with 10 CPUs. Docker Desktop's VM has 7.65 GB of memory.
- **Stack:** the whole Compose stack shares that VM:
  - 3 Kafka 4.2.1 brokers (RF 3, `acks=all`, transactions),
  - 2 shards, each a primary plus a hot standby,
  - 2 gateways,
  - the risk service and the market data service,
  - Postgres and Prometheus.
- **Load:** the replayer runs on the host, open loop. Latency is measured from each order's intended send time, so queueing is never hidden.
- **Run:** the 30 Dec 2019 ITCH day for 10 symbols. The pre-market is fast-forwarded (66,726 orders), then the first minute after the open is paced (167,107 orders) at 1× or 5× speed.
- **Repetitions:** one run per configuration, so allow for noise between runs.

Scripts: `bench/sweep.sh` (batch cap × speed), `bench/recovery.sh` (cold restart) and `bench/summarize.py`.

## Batch size trade-off and burst behaviour

Client-observed latency (L1) of the paced orders:

| Batch cap | Speed | p50 | p90 | p99 | p99.9 | Transactions | Events per transaction |
|---|---|---|---|---|---|---|---|
| 16 | 1× | 76.7 s | 127 s | 141 s | 142 s | 12,444 | 15.6 |
| 128 | 1× | 10.1 s | 25.4 s | 28.3 s | 28.7 s | 2,274 | 103 |
| 1024 | 1× | **181 ms** | 1.53 s | 7.67 s | 8.29 s | 3,657 | 64 |
| 2048 | 1× | 551 ms | 2.21 s | 8.00 s | 8.58 s | 1,926 | 121 |
| 16 | 5× | 86.6 s | 111 s | 124 s | 125 s | 10,820 | 15.6 |
| 128 | 5× | 33.3 s | 54.9 s | 59.9 s | 60.5 s | 1,847 | 127 |
| 1024 | 5× | 13.5 s | 17.8 s | 18.4 s | 18.5 s | 240 | 974 |
| 2048 | 5× | 9.40 s | 12.9 s | 14.7 s | 14.7 s | 129 | 1,813 |

With a cap of 16, 41,993 orders (1×) and 67,221 orders (5×) were still unanswered when the replayer stopped waiting. Every other configuration answered every order.

### Where the time goes

Per-stage p50 / p99, measured by the gateway for every request of the run, fast-forward included (`gateway/StageLatency`, from the `gw-ns`, `poll-ns` and `eng-ns` headers):

| Batch cap | Speed | append_ack | gateway_to_poll | poll_to_match | match_to_consume | consume_to_flush |
|---|---|---|---|---|---|---|
| 16 | 1× | 43 ms / 1.99 s | 61.1 s / 140 s | 328 ms / 1.35 s | 25 ms / 120 ms | 0.1 ms / 2.1 ms |
| 128 | 1× | 31 ms / 2.10 s | 10.5 s / 28.4 s | 57 ms / 686 ms | 50 ms / 323 ms | 0.5 ms / 12 ms |
| 1024 | 1× | 25 ms / 1.83 s | 335 ms / 8.09 s | 1.2 ms / 32 ms | 59 ms / 793 ms | 0.9 ms / 52 ms |
| 2048 | 1× | 62 ms / 2.97 s | 954 ms / 8.27 s | 5.0 ms / 217 ms | 133 ms / 1.29 s | 1.4 ms / 35 ms |
| 16 | 5× | 461 ms / 2.42 s | 64.0 s / 123 s | 306 ms / 1.97 s | 24 ms / 127 ms | 0.1 ms / 1.7 ms |
| 128 | 5× | 1.66 s / 4.01 s | 30.8 s / 59.9 s | 41 ms / 254 ms | 50 ms / 21.6 s | 0.4 ms / 15 ms |
| 1024 | 5× | 1.01 s / 2.56 s | 12.4 s / 18.1 s | 4.2 ms / 89 ms | 121 ms / 1.18 s | 2.4 ms / 35 ms |
| 2048 | 5× | 726 ms / 3.83 s | 9.16 s / 14.3 s | 7.3 ms / 129 ms | 210 ms / 2.21 s | 2.2 ms / 58 ms |

The stages:
- **append_ack:** the gateway's append was acknowledged by Kafka.
- **gateway_to_poll:** the time until the engine polled the order.
- **poll_to_match:** waiting in the batch, plus matching.
- **match_to_consume:** the transaction commit, plus the gateway's read-committed fetch.
- **consume_to_flush:** routing the report and writing it to the client's socket.

### Reading it

- **Almost all of the latency is waiting for the engine to poll the order** (`gateway_to_poll`). Matching takes milliseconds, and so does routing the report back.
- **The engine loop is serial.** It polls, matches, publishes and then blocks on the commit before it polls again, so commits per second cap the throughput.
  - **Small batches:** a cap of 16 commits about 15 events per transaction. It cannot keep up with the 1× open (about 2,800 orders/s), and the queue grows for the whole run.
  - **Large batches:** they keep up at 1×, but each commit gets longer (`match_to_consume` p50: 59 ms at cap 1024, 133 ms at cap 2048). That is the likely reason cap 2048 shows a higher p50 than cap 1024 here, though run-to-run noise may also play a part.
- **At 5× (about 14,000 orders/s), no setting keeps up on this laptop.** At caps 1024 and 2048 the batches fill up (974 and 1,813 events per transaction), which means the engines are saturated. One Docker VM is also running the brokers, both sinks, the services and Postgres at the same time.
- **Next step for latency:** overlap the next batch's matching with the previous transaction's commit, so the commit stops blocking the poll. Kafka allows only one open transaction per producer, but matching does not need one. The plan schedules this for Week 6, with the batch-size chart re-measured on separate EKS nodes.

## Cold-restart recovery

A standby of shard 1 was killed after 5 ITCH minutes at 5× and started again. The time is measured from process start until its lag fell to 100 events or fewer.

| Mode | Log end | Restored from | Recovery |
|---|---|---|---|
| Snapshot + replay | 227,468 | snapshot at 200,198 | **447 ms** |
| Full replay | 228,105 | (none) | 612 ms |

At this log size, a full replay is only slightly slower: the engine replays about 370,000 events per second (228,105 events in 0.61 s, JVM start included). The snapshot path pays back as the log grows. Replay time grows linearly with the log, while restore plus replay stays bounded by the snapshot interval (every 50,000 events or 30 s). Week 4's chaos scenario 8 (`../2026-11-29-week4-chaos/`) measured a median of 0.28 s on 10 cold restarts.

## Files

- `sweep-summary.md`: the tables above, as written by `bench/summarize.py`.
- `sweep/cap-<cap>-x<speed>/`, one folder per run:
  - `summary.txt`: the replayer summary.
  - `stages-a.json` and `stages-b.json`: each gateway's `/stages`.
  - `engines.jsonl`: each node's `/status` at the end.
- `recovery.jsonl`: the two recovery runs.
