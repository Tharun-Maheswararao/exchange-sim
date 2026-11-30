# C++ feed handler integration

`exsim_subscriber` is the fourth party in the book comparison (verifier check 7). It subscribes to the exchange's market data feed ([`spec/md-feed.md`](../../spec/md-feed.md)) and rebuilds every book. At EndOfDay it computes each symbol's book digest ([`spec/digest.md`](../../spec/digest.md) §4) from its own books.

It is built on [itch_feed_handler](https://github.com/Tharun-Maheswararao/itch_feed_handler), a separate project, whose headers it uses unchanged:
- **Parser:** `fh::decode`, the ITCH 5.0 parser, decodes the book messages (R, A, E, X, D) exactly as it does for a Nasdaq file.
- **Optimized book:** `fh::FifoBook`, the order-level book with every order's queue position and no heap allocations.
- **Reference book:** `fh::GoldenFifoBook`, the slow, simple book. It runs side by side with the optimized one, so the handler checks itself too.

This directory adds only what is specific to this exchange:
- the TCP subscriber,
- the snapshot (`S`) and end-of-day digest (`G`) messages,
- the digest itself: XXH64 ported from `engine-core`, and the canonical order walk.

## Build and test

```bash
cmake -S integration/feed-handler -B build/feed-handler
```

```bash
cmake --build build/feed-handler -j 4 && ctest --test-dir build/feed-handler
```

CMake fetches itch_feed_handler at a pinned commit. To build against a local checkout instead, add `-DFH_SOURCE_DIR=/path/to/itch_feed_handler`.

`test_feed` checks the port against values computed by the Java code: XXH64 test vectors, and book digests after adds, partial cancels, a replace that loses priority, executions and a snapshot rebuild. A difference of one byte in the digest definition fails here, not in a chaos run.

## Run

```bash
build/feed-handler/exsim_subscriber --port 7100 --shards 2 --out feed-digests.json
```

What it does:
1. **Subscribes** before the first order and stays on the feed all day. It asks for a large receive buffer so it is never the slow subscriber.
2. **Reconnects** if the feed service restarts (chaos scenario 7). The snapshot sent on every join rebuilds both books from scratch.
3. **Records digests** for each `G` message (one per symbol with resting orders, at EndOfDay). It stores the engine's digest from the feed and its own digests from both books.
4. **Exits** once EndOfDay has arrived from every shard and the EndOfDay cancels, which follow the digests, have emptied both books. If the books never empty, it exits after the feed has been quiet for 20 s (`--idle-exit-ms`), and the verifier reports the orders left over.

The output file lists every symbol's three digests, plus:
- the residual orders left in each book,
- book anomaly counters (unknown references, overfills), which must be 0,
- the number of snapshots and reconnects.

`chaos/run.sh` runs it in every chaos run and passes its output to the verifier.

## What check 7 compares

For every symbol with resting orders at EndOfDay, all of these must be equal:

| Party | Source |
|---|---|
| Golden model | The verifier replays the whole `orders` log through the independent golden engine |
| Primary | The `BookDigest` record committed to `exec-reports` |
| Every engine node | Each node's own EndOfDay digests, on its `/digests` endpoint (primary and standby, computed independently) |
| C++ `FifoBook` | Rebuilt from the market data feed |
| C++ `GoldenFifoBook` | Rebuilt from the same feed by the reference book |

The feed passes through two hops on the way: the engine's `md-updates` output, then the market data service's rebuild and re-encoding.
