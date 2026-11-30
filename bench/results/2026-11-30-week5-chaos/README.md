# Week 5 chaos results (30 Nov 2026)

The full Compose suite again, now with **check 7**: the four-way book digest match. At EndOfDay, these must all agree for every symbol:
- the golden model,
- the primary's committed `BookDigest`,
- every engine node's `/digests`,
- the C++ feed handler's two books (itch_feed_handler's FifoBook and GoldenFifoBook), rebuilt from the market data feed over TCP (`integration/feed-handler`).

The setup is the same as Week 4 (`../2026-11-29-week4-chaos/README.md`): Docker Compose on a laptop, 3 Kafka 4.2.1 brokers, 2 shards with a primary and a hot standby each, two gateways, the risk and market data services, Postgres, a 3 s lease and a batch cap of 2,048. In every run the C++ subscriber starts before the replay and stays connected until EndOfDay.

## Summary

**120 of 120 runs passed. Check 7 passed in every run.**

| # | Fault | Passed | Failover median | Min | Max |
|---|---|---|---|---|---|
| 1 | SIGKILL the primary, restart it | **10/10** | 3.70 s | 2.38 s | 6.19 s |
| 2 | Pause the primary 9 s (hook / `docker pause`) | **10/10** | 3.32 s | 2.90 s | 6.02 s |
| 3 | Network partition of the primary (3× lease) | **10/10** | 4.00 s | 3.32 s | 6.83 s |
| 4 | SIGKILL one broker, restart after 15 s | **10/10** | — | | |
| 5 | Rolling restart of all three brokers | **10/10** | — | | |
| 6 | SIGKILL a gateway, restart after 5 s | **10/10** | — | | |
| 7 | SIGKILL the market data / fills service | **10/10** | — | | |
| 8 | SIGKILL the standby, cold restart | **10/10** | — | | |
| 9 | Slow market data subscriber | **10/10** | — | | |
| 10 | Lagging standby (paused 30 s), then SIGKILL the primary | **10/10** | 5.42 s | 3.10 s | 7.97 s |
| 11 | SIGKILL the risk service, then the kill switch | **10/10** | — | | |
| 12 | Postgres down 30 s | **10/10** | 32.9 s | 31.3 s | 40.0 s |

Failover times are in line with Week 4 (3.4–3.8 s medians for scenarios 1–3).

**Across the 120 runs, the verifier checked 28.3 million orders and 3.0 million fills.** It found:
- 0 lost orders,
- 0 requests without exactly one response,
- 0 orders left open after EndOfDay,
- 0 duplicate fills,
- 0 differences between either Postgres sink and Kafka,
- 0 mismatches against the golden model: 318,484 committed checkpoints compared, plus the final chain and state digest on every node,
- 0 aborted records delivered to clients (32,228 aborted records were in the log),
- 0 reports missing from, or delivered twice to, any client,
- 0 live divergences,
- 0 book digest mismatches: 1,200 symbol books (10 per run), each matched five ways.

The C++ feed handler decoded 45.5 million feed messages across the runs, with 0 unknown order references, 0 overfills, and 0 orders left in its books after the EndOfDay cancels.

## Scenario details

### Feed service restart (scenario 7)

Killing the market data service also drops the feed. While it was down, the C++ subscriber kept reconnecting every 250 ms; Docker's port proxy accepts each attempt and then closes it. When the service came back, the subscriber joined, received a fresh snapshot, rebuilt both books from scratch, and still matched the engine's digests at EndOfDay in all 10 runs.

### Snapshot recovery (scenario 8)

| Restored from | Runs | Median | Min | Max |
|---|---|---|---|---|
| A snapshot (offsets 23,471–50,163) | 4 | 0.37 s | 0.22 s | 0.61 s |
| Nothing (full replay) | 6 | 0.69 s | 0.27 s | 4.41 s |

The harness picks the shard at random. This time it picked shard 0 in 8 runs (Week 4: 2). Shard 0 carries fewer events than shard 1, so it doesn't reach the 50,000-event mark early, and its first snapshot comes from the 30 s timer. A standby killed before that has nothing to restore and replays the whole log. That's correct behaviour, and it's still fast at this log size (`../2026-11-30-week5-local/README.md` has the comparison). The 4.41 s run replayed while the paced replay was at full rate.

### Slow subscriber (scenario 9)

A subscriber that reads one frame every 5 ms was conflated once, then disconnected, in all 10 runs. The market data service's heap peaked at 69–89 MB. The C++ subscriber connected at the same time was unaffected.

### Kill switch (scenario 11)

After the risk service restarted, positions in Postgres matched Kafka exactly (check 4a). The kill switch's MassCancel cancelled between 470 and 4,333 resting orders per run on both shards, and none of the account's new orders reached the log afterwards (check 11).

## Bugs found on the way

The suite itself found nothing this time. Running the same scenarios on kind first (`../2026-11-30-week5-kind/README.md`) surfaced two bugs in the C++ feed handler, which would also have failed check 7 here:
- It exited 3 s after EndOfDay, which could be before the EndOfDay cancels arrived.
- After a reconnect, its two books' anomaly counters no longer matched.

Both were fixed before this run.

## Files

- `scenario-N.jsonl`: one line per run. Same fields as Week 4: shard, victim, variant, fault delay, failover time, unanswered orders, scenario-specific fields and the verifier result.
