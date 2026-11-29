# Chaos harness

`chaos/run.sh` runs randomized fault-injection tests against the full Compose stack. The stack is 3 Kafka brokers, a primary and a hot standby per shard, the gateway, and Postgres for engine leases.

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50 chaos/run.sh <scenario> <runs> [paced-minutes]
```

## What one run does

1. Tears the stack down and starts a fresh one. It waits for the gateway and for a primary on every shard.
2. Starts the ITCH replay in the background: 10 symbols, the pre-market fast-forwarded, then 1 minute paced at real speed.
3. Waits a random delay, picks a random shard, and injects the scenario's fault.
4. Measures **failover time**: from the fault to the moment the shard's new primary finished promotion. The promotion time comes from the engine's `/status`.
5. Waits for the replay to finish, writes `EndOfDay` into every `orders` partition, and runs the verifier.
6. Appends one JSON line to `build/chaos/<scenario>/results.jsonl`. Per-run logs (`replay.log`, `verify.log`, `engines.log`, `sent.csv`, `responses.csv`, `reports.csv`) are kept in `build/chaos/<scenario>/run-N/`.

## Scenarios

| # | Fault | What it proves |
|---|---|---|
| baseline | None | The verifier passes on a clean run |
| 1 | SIGKILL the primary, restart it 1 s later | Failover. The restarted node boots as standby, rebuilds its state from the log, and doesn't fence the new primary |
| 2 | Pause the primary for 3× the lease. Odd runs use the in-process hook, which sleeps after sending a batch and before committing, leaving a transaction open. Even runs use `docker pause` | The zombie can't commit when it wakes: Kafka fences it, or its own lease check stops it first. Its open transaction is aborted and never reaches a client. It rejoins as standby and ends on the same state |
| 10 | Pause the standby 30 s, unpause, then SIGKILL the primary | A lagging standby catches up, then promotes. Failover time includes the catch-up |

Scenarios 3–9, 11 and 12 arrive in Week 4. They need Toxiproxy, the Postgres sinks, the risk service and the market data service.

## What the verifier checks (Week 3)

| Check | Meaning |
|---|---|
| 1 no lost orders | Every order the client sent is in `orders`, or was answered `Busy` |
| 2a one response per request | Every client request in the log got exactly one direct response, at its own offset. A double publication would show up here |
| 2b exactly one terminal state | Every accepted order is filled or cancelled exactly once (EndOfDay cancels the rest) |
| 3 no duplicate fills | Fill identity (shard, source offset, match number, side) is unique in committed `exec-reports` |
| 5 full-history hash match | Every chain checkpoint any primary ever committed equals the golden model's chain at that offset, replaying `orders` as it landed |
| 6 final state | Every engine node (primaries, standbys, restarted zombies) ends on the golden model's chain value and state digest |
| 8 aborted writes stay hidden | Aborted records (in the `read_uncommitted` view but not the `read_committed` one) never reached any client. In hook runs, an aborted transaction must actually be present |
| 10 no live divergence | No engine node saw a checkpoint that disagreed with its own chain |

## The in-process hook

```bash
docker exec <engine container> sh -c 'echo 9000 > /tmp/pause-before-commit'
```

The node deletes the file and sleeps 9,000 ms inside its next transaction, after sending and before committing.
