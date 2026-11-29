package exsim.replayer;

import exsim.core.model.OrdType;
import exsim.core.model.Side;
import exsim.protocol.Wire;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Maps ITCH messages for the selected symbols to client orders (spec/itch-mapping.md).
 * Each account is its own session; sessions are numbered 1..accounts.
 */
final class OrderMapper {

    /** One client message to send, with the ITCH time it corresponds to. */
    record Planned(long itchNs, long sessionId, Wire message) {
    }

    @FunctionalInterface
    interface Sink {
        void accept(Planned p);
    }

    private static final class Resting {
        final long session;
        final String symbol;
        final Side side;
        long clOrdId;
        long price;
        long totalQty; // our order's total quantity (includes executed shares)
        long remaining; // ITCH's view of remaining shares
        long executed; // ITCH's executed shares

        Resting(long session, String symbol, Side side, long clOrdId, long price, long qty) {
            this.session = session;
            this.symbol = symbol;
            this.side = side;
            this.clOrdId = clOrdId;
            this.price = price;
            this.totalQty = qty;
            this.remaining = qty;
        }
    }

    private final Set<String> symbols;
    private final int accounts;
    private final Map<Long, Resting> byRef = new HashMap<>();
    private final long[] nextClOrdId;
    final Map<Character, Long> itchCounts = new TreeMap<>();
    final Map<String, Long> itchExecutedShares = new TreeMap<>();
    final Map<String, Long> planned = new TreeMap<>();

    OrderMapper(Set<String> symbols, int accounts) {
        if (accounts < 2) {
            throw new IllegalArgumentException("need at least 2 accounts");
        }
        this.symbols = symbols;
        this.accounts = accounts;
        this.nextClOrdId = new long[accounts + 1];
    }

    static long mix(long z) {
        z += 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    long accountForRef(long ref) {
        return 1 + Math.floorMod(mix(ref), accounts);
    }

    /** A different account from the resting order's, so self-trade prevention doesn't fire. */
    long aggressorAccount(long restingAccount, long matchNumber) {
        long step = 1 + Math.floorMod(mix(matchNumber), accounts - 1);
        return 1 + (restingAccount - 1 + step) % accounts;
    }

    /** Next clOrdId for a session; also used for Busy retries, so ids stay strictly increasing. */
    long nextCl(long session) {
        return ++nextClOrdId[(int) session];
    }

    private void emit(Sink sink, long ns, long session, Wire m, String kind) {
        planned.merge(kind, 1L, Long::sum);
        sink.accept(new Planned(ns, session, m));
    }

    void onMessage(byte[] m, int len, Sink sink) {
        char type = (char) m[0];
        itchCounts.merge(type, 1L, Long::sum);
        long ns = ItchReader.timestamp(m);
        switch (type) {
            case 'A', 'F' -> {
                String sym = ItchReader.symbol(m, 24);
                if (!symbols.contains(sym)) {
                    return;
                }
                long ref = ItchReader.u64(m, 11);
                Side side = m[19] == 'B' ? Side.BUY : Side.SELL;
                long shares = ItchReader.u32(m, 20);
                long price = ItchReader.u32(m, 32);
                long session = accountForRef(ref);
                long cl = nextCl(session);
                byRef.put(ref, new Resting(session, sym, side, cl, price, shares));
                emit(sink, ns, session, new Wire.NewOrderMsg(cl, sym, side, OrdType.LIMIT, shares, price), "add");
            }
            case 'E', 'C' -> {
                Resting r = byRef.get(ItchReader.u64(m, 11));
                if (r == null) {
                    return;
                }
                long shares = ItchReader.u32(m, 19);
                long match = ItchReader.u64(m, 23);
                long price = type == 'C' ? ItchReader.u32(m, 32) : r.price;
                itchExecutedShares.merge(r.symbol, shares, Long::sum);
                long session = aggressorAccount(r.session, match);
                long cl = nextCl(session);
                emit(sink, ns, session, new Wire.NewOrderMsg(cl, r.symbol, r.side.opposite(), OrdType.IOC, shares, price),
                        "ioc");
                r.executed += shares;
                r.remaining -= shares;
                if (r.remaining <= 0) {
                    byRef.remove(ItchReader.u64(m, 11));
                }
            }
            case 'X' -> {
                long ref = ItchReader.u64(m, 11);
                Resting r = byRef.get(ref);
                if (r == null) {
                    return;
                }
                long cancelled = ItchReader.u32(m, 19);
                r.remaining -= cancelled;
                r.totalQty -= cancelled;
                long cl = nextCl(r.session);
                emit(sink, ns, r.session, new Wire.ReplaceMsg(cl, r.clOrdId, r.symbol, r.totalQty, r.price), "reduce");
                r.clOrdId = cl;
                if (r.remaining <= 0) {
                    byRef.remove(ref);
                }
            }
            case 'D' -> {
                Resting r = byRef.remove(ItchReader.u64(m, 11));
                if (r == null) {
                    return;
                }
                emit(sink, ns, r.session, new Wire.CancelMsg(nextCl(r.session), r.clOrdId, r.symbol), "cancel");
            }
            case 'U' -> {
                Resting r = byRef.remove(ItchReader.u64(m, 11));
                if (r == null) {
                    return;
                }
                long newRef = ItchReader.u64(m, 19);
                long shares = ItchReader.u32(m, 27);
                long price = ItchReader.u32(m, 31);
                long cl = nextCl(r.session);
                r.totalQty = r.executed + shares;
                r.remaining = shares;
                r.price = price;
                emit(sink, ns, r.session, new Wire.ReplaceMsg(cl, r.clOrdId, r.symbol, r.totalQty, price), "replace");
                r.clOrdId = cl;
                byRef.put(newRef, r);
            }
            default -> {
                // P/Q trades, system, admin and other messages are skipped (counted above).
            }
        }
    }

    int restingTracked() {
        return byRef.size();
    }
}
