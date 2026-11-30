# Market data feed

**Status:** implemented in Week 4 (`md-query-service`: `FeedCodec`, `BookState`, `BookKeeper`). Consumed since Week 5 by the C++ feed handler (`integration/feed-handler`), the fourth party in verifier check 7.

## 1. Transport

- **Connection:** TCP to the market data service, port 7100. No logon: on connect, the service sends a snapshot of every book, then live updates.
- **Framing:** each message is `u16 big-endian length | message`, the same as an ITCH 5.0 file.
- **Byte order:** all integers are big-endian, as in ITCH.

## 2. Messages

Layouts follow Nasdaq TotalView-ITCH 5.0. Every message starts with the ITCH common header:

```
u8  type
u16 stock locate      (per-symbol index, assigned by the service; announced by 'R')
u16 tracking number   (always 0)
u48 timestamp         (nanoseconds since midnight UTC, from the engine's publish time)
```

| Type | Length | Name | Fields after the header |
|---|---|---|---|
| `R` | 39 | Stock directory | stock[8]. The remaining ITCH fields are zero. Sent before a symbol's first message and in every snapshot |
| `A` | 36 | Add order | u64 order reference, side (`B`/`S`), u32 shares, stock[8], u32 price |
| `E` | 31 | Order executed | u64 order reference, u32 executed shares, u64 match number |
| `X` | 23 | Order cancel (partial) | u64 order reference, u32 cancelled shares |
| `D` | 19 | Order delete | u64 order reference |
| `H` | 25 | Trading action | stock[8], state (`H` halted / `T` trading), reserved, reason[4] |
| `S` | 12 | System event | event code: `R` snapshot start, `r` snapshot end, `C` end of day |
| `G` | 27 | Book digest (custom) | stock[8], u64 digest: the engine's per-symbol book digest at end of day |

**Values:**
- **Order reference** = the engine order id: shard in the top 8 bits, the `orders` offset of the NewOrder in the low 56. It is unique across shards.
- **Prices** keep ITCH's 4 implied decimals.
- **Match number** = `(source offset << 8) | matchSeq`.

## 3. Book semantics

These match the engine (`spec/matching.md`):
- `E` reduces an order; the order leaves the book when its shares reach zero. There is no separate delete after a full execution.
- `X` reduces in place and keeps priority.
- A replace that loses priority arrives as `D` followed by `A` with the same order reference, which moves the order to the back of its price level.

## 4. Snapshots and slow consumers

- **On connect:** `S(R)`, then `R` for every symbol (plus `H` if halted), then an `A` for every resting order in canonical order (BUY before SELL, best price first, then arrival), then `S(r)`. Live messages follow.
- **Slow consumers:** each subscriber has a bounded queue of live messages (20,000 by default).
  - On the first overflow, the queue is replaced by a fresh snapshot (conflation). The consumer rebuilds from scratch on seeing `S(R)`.
  - A second overflow within 10 seconds disconnects the subscriber.
  - Memory per subscriber is bounded by book size plus the queue.

## 5. End of day and the digest check

At EndOfDay, the engine publishes its per-symbol book digests (`spec/digest.md` §4) before cancelling every resting order. The feed carries them as `G` messages, followed by `S(C)`, then the `D` messages for the cancellations.

A consumer can compute the same per-symbol digest from its own book when it sees the first `G`:

```
XXH64( stock[8] ‖ for each resting order, BUY before SELL, best price first, then arrival:
       u8 side (1 = BUY, 2 = SELL) ‖ i64 price ‖ i64 order reference ‖ i64 shares )   (little-endian)
```

It should equal the `G` value. The market data service does this check itself (`/feed` reports `digestMatches` and `digestMismatches`). The C++ feed handler does it with both of its books and writes the results for verifier check 7, which makes it the fourth independent party in the book comparison (plan 9.3).
