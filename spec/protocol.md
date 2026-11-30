# Order entry protocol

**Status:** implemented in Week 2.
- Codec: `protocol` module (`Wire`, `WireCodec`).
- Server: `gateway`.
- Client: `replayer`.

## 1. Framing

TCP, one connection per session. Every message is:

```
u16 length   (bytes after this field, little-endian; covers type + body)
u8  type     (uppercase = client → gateway, lowercase = gateway → client)
... body (fixed layout per type, little-endian)
```

Prices are `i64` with 4 implied decimals. Symbols are 8 ASCII bytes, right-padded with spaces. The maximum frame body is 65,535 bytes.

## 2. Client → gateway

| Type | Message | Body |
|---|---|---|
| `L` | Logon | i64 sessionId, 16 bytes credentials, u8 n, n × i64 resume offset |
| `H` | Heartbeat | — |
| `O` | Logout | — |
| `N` | NewOrder | i64 clOrdId, sym symbol, u8 side, u8 type, i64 qty, i64 price |
| `X` | Cancel | i64 clOrdId, i64 origClOrdId, sym symbol |
| `R` | CancelReplace | i64 clOrdId, i64 origClOrdId, sym symbol, i64 newQty, i64 newPrice |

- **Why cancels and replaces carry the symbol:** it routes them to the shard that holds the original order, as in FIX.
- **Gateway-filled fields:** the gateway sets the account (from the session; one account per session for now) and the receive timestamp, carried as a Kafka header. Neither is client-controlled.
- **Rejected at the gateway:** a malformed message, any message before logon, or a clOrdId below 1 closes the connection.

## 3. Gateway → client

| Type | Message | Body |
|---|---|---|
| `l` | LogonAck | u8 shard count |
| `z` | LogonRejected | u8 reason (1 = session already connected, 2 = bad logon, 3 = account owned by another gateway) |
| `h` | Heartbeat | — |
| `r` | Report | u8 shard, i64 exec-reports offset, engine output (canonical encoding, tag included; `spec/digest.md` §2) |
| `b` | Busy | i64 clOrdId: the order never reached the log |
| `j` | RiskRejected | i64 clOrdId, u8 reason (1 max order qty, 2 max notional, 3 max open orders, 4 max position, 5 blocked by the kill switch): the order never reached the log |
| `w` | Watermark | u8 shard, i64 offset: everything up to and including this offset has been delivered |

## 4. Session rules

1. **clOrdId** strictly increases per session, starting at 1. Gaps are allowed. Cancels and replaces use fresh clOrdIds.
2. **Resume vector:** `resume[s]` is the **next** exec-reports offset the client wants on shard `s`, i.e. the highest offset seen plus 1, or 0 for the start. `−1` means "start live at the current end". On logon:
   1. The gateway notes its current position P per shard.
   2. It replays the session's reports from `resume[s]` up to P.
   3. It sends reports at or above P that arrived meanwhile.
   4. Then it goes live.

   The client drops any report at or below a `(shard, offset)` it has already seen.
3. **Watermarks:** about once a second the gateway sends `Watermark(shard, offset)` for every shard, always after that session's reports up to that offset. The client advances its vector from them too, so a quiet session still resumes from a recent offset. Watermarks are only sent once the session is live, so the first watermark per shard also means "replay finished".
4. **Resend after reconnect:** the client resends every order without a response, in original order, with the same clOrdId. Copies that already reached the log come back as `DuplicateIgnored`, and their real outcome arrives through the replay. The replayer's client waits for the first watermark on every shard (replay finished) before resending, which keeps the duplicates few.
5. **Busy:** retry with a **new** clOrdId and record the link. Reusing the old one would be ignored as a duplicate. The replayer keeps an alias from the old clOrdId to the new one, so later cancels and replaces that reference the old id are rewritten before sending.
6. **Heartbeats:** the client sends one at least every second. The gateway sends one after 1 s without writes, and closes the connection after 3 s with no inbound bytes.
7. **One connection per session:** a second logon for a connected session gets `LogonRejected(1)`.
8. **Gateways and ownership:** each account is owned by one gateway at a time (a lease in Postgres, judged by the database clock).
   - A logon to a gateway that doesn't own the account waits up to ownership TTL + 2 s for the other gateway's lease to lapse, then takes the account over.
   - On takeover, it rebuilds the account's risk state from the risk service's snapshot plus a catch-up from the log. Only then does it acknowledge the logon.
   - If the owner is still alive, the logon gets `LogonRejected(3)`.
   - The replayer starts each session at its home gateway (`(session − 1) mod n`) and fails over to the others, preferring whichever gateway last accepted it.
9. **Backpressure:** when a session has more than 10,000 orders without a response, the gateway stops reading its socket until fewer than 5,000 remain (Netty `autoRead`).

## 5. Ordering guarantee

The engine's duplicate check depends on per-session order within a partition. Each connection is handled on one Netty event loop, and every gateway sends through one idempotent producer (at most 5 requests in flight, so retries keep order). A session's orders therefore reach each partition in the order they arrived on the socket. `GatewayHandlerTest` checks this with interleaved sessions.
