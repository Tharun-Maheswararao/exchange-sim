# ITCH to client orders

**Status:** implemented in Week 2 (`replayer` module; `OrderMapper`, `ItchReader`). Input: one Nasdaq TotalView-ITCH 5.0 day file. Week 3 added reconnect-and-resend and `Busy` retries (`Client`).

## 1. Message mapping

| ITCH message | Becomes |
|---|---|
| `A` / `F` Add Order | NewOrder LIMIT (resting) at the ITCH price and shares |
| `E` Order Executed | Synthetic IOC on the opposite side, for the executed shares, at the resting order's price |
| `C` Order Executed With Price | Same as E, at the execution price printed in the message |
| `X` Order Cancel | CancelReplace reducing the quantity by the cancelled shares (keeps priority) |
| `D` Order Delete | Cancel |
| `U` Order Replace | CancelReplace to the new price and shares; the new ITCH order reference maps to the new clOrdId |
| `P`, `Q` trades; system, admin and other messages | Skipped; counts logged per type |

Why E and C become IOCs: ITCH adds are resting orders that didn't cross. Replaying only adds would build a book that never trades. Executions are what reveal the aggressive orders.

## 2. Accounts and sessions

- **Account** = 1 + splitmix64(ITCH order reference) mod N (default N = 32).
- **Session** = account. One account per session; the gateway takes the account from the session, so the wire protocol carries none.
- **Home gateway** = session mod G (from Week 4, when several gateways run).
- **Synthetic IOC account:** chosen so it differs from the resting order's account, so self-trade prevention doesn't fire on the intended match: `1 + (restingAccount − 1 + 1 + splitmix64(matchNumber) mod (N − 1)) mod N`. Self-trades can still happen when book divergence makes the IOC hit a different order (813 of 368,456 orders in the Week 2 run).
- **Total quantity:** CancelReplace carries the new **total** quantity. X sets it to the previous total minus the cancelled shares. U sets it to the shares already executed (per ITCH) plus the new shares.

## 3. Bookkeeping

The replayer keeps a map of `ITCH order reference → (session, current clOrdId, expected remaining shares)`. It updates the entry on every X, U, E, C and D, and drops it when the order is fully executed or deleted.

## 4. Divergence (expected, measured)

The replayed book will drift from Nasdaq's: hidden liquidity (P messages) is skipped, and a synthetic IOC can hit a different order at the same price.

- A `CancelRejected(UNKNOWN_ORDER)` for an order this exchange already filled or cancelled counts as a **divergence event**, not an error.
- Report the divergence rate per symbol.
- **Fill-ratio sanity range:** executed shares per symbol here versus ITCH E+C shares for the replayed span. Baseline from the Week 2 run (10 symbols, pre-market plus 09:30–09:35): **0.900 overall**, 0.86–0.97 per symbol, with 0.64% of orders as divergence events (`bench/results/2026-11-28-week2-replay-5min.txt`). Treat a total below 0.85 as a regression.

## 5. Sending

- **Pre-market fast-forward.** Messages before `--start` are sent at `--ff-rate` (default 20,000/s) to build the book. They are not used for latency.
- **Open loop from `--start`.** Each order's intended send time is its offset from `--start` divided by `--speed`. Latency is measured from the intended time to the first response, so queueing delay isn't hidden.
- **Modes:** ITCH-paced today. A constant-rate mode for throughput sweeps arrives with the benchmarks.
- **Sent log** (`sent.csv`): `session, clOrdId, intendedNs, actualNs, paced`.
- **Response log** (`responses.csv`): `session, clOrdId, type, shard, offset, latencyNs`.
- **Report log** (`reports.csv`): `session, shard, offset` for every exec report a client accepted. Verifier check 8 uses it.
- **Per-session report counts** (`reports-per-session.csv`): used by `replayer resume-check`.

## 6. Symbol selection

`replayer scan --itch FILE --until 10:00:00` ranks symbols by executions. On 30 Dec 2019 it read 39.5 million messages up to 10:00 in 1.3 s.

Chosen set: **AAPL, AMD, TSLA, NIO, MSFT, MU, FB, AMZN, INTC, NVDA**. These are liquid single stocks from the top of the ranking. ETFs (SPY, QQQ) and small caps with unusual flow were skipped for now.
