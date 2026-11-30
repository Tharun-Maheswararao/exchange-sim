package exsim.risk;

import exsim.core.model.OrdType;
import exsim.core.model.Output;
import exsim.core.model.Output.Accepted;
import exsim.core.model.Output.Cancelled;
import exsim.core.model.Output.DuplicateIgnored;
import exsim.core.model.Output.Fill;
import exsim.core.model.Output.Rejected;
import exsim.core.model.Output.Replaced;
import exsim.core.model.Side;
import exsim.protocol.RiskLimits;
import exsim.protocol.Wire;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory pre-trade risk for the accounts a gateway owns (plan section 8).
 *
 * <p>Exposure is counted the moment an order passes the check, before Kafka or the engine
 * has seen it. Rejects and duplicates release it; fills move it into the position; cancels
 * release the remaining quantity; replaces adjust it. Every in-flight order is therefore
 * counted before the next check, so in steady state limits cannot be overshot.
 *
 * <p>Thread-safe: each account's state is guarded by its own monitor (the event loop checks,
 * the report router applies reports).
 */
public final class RiskBook {

    public enum Decision {
        OK(0), MAX_ORDER_QTY(Wire.RiskRejected.MAX_ORDER_QTY), MAX_NOTIONAL(Wire.RiskRejected.MAX_NOTIONAL),
        MAX_OPEN_ORDERS(Wire.RiskRejected.MAX_OPEN_ORDERS), MAX_POSITION(Wire.RiskRejected.MAX_POSITION),
        BLOCKED(Wire.RiskRejected.BLOCKED);

        public final int wireCode;

        Decision(int wireCode) {
            this.wireCode = wireCode;
        }
    }

    private record Pending(String symbol, Side side, long qty) {
    }

    private static final class Live {
        final String symbol;
        final Side side;
        long leaves;

        Live(String symbol, Side side, long leaves) {
            this.symbol = symbol;
            this.side = side;
            this.leaves = leaves;
        }
    }

    /** One account's positions and open exposure. */
    private static final class Account {
        final Map<String, Long> position = new HashMap<>();
        final Map<String, long[]> exposure = new HashMap<>(); // symbol → [buy, sell]
        final Map<Long, Pending> pending = new HashMap<>(); // clOrdId → reserved, not yet accepted
        final Map<Long, Live> live = new HashMap<>(); // orderId → open order
        long openOrders;

        long[] exposure(String symbol) {
            return exposure.computeIfAbsent(symbol, s -> new long[2]);
        }

        void addExposure(String symbol, Side side, long qty) {
            exposure(symbol)[side == Side.BUY ? 0 : 1] += qty;
        }
    }

    private final ConcurrentHashMap<Long, RiskLimits> limits = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Account> accounts = new ConcurrentHashMap<>();
    private volatile RiskLimits defaults;

    public RiskBook(RiskLimits defaults) {
        this.defaults = defaults;
    }

    public void setLimits(long account, RiskLimits l) {
        limits.put(account, l);
    }

    public RiskLimits limits(long account) {
        return limits.getOrDefault(account, defaults);
    }

    /** True once the account is tracked here (this gateway owns it). */
    public boolean tracks(long account) {
        return accounts.containsKey(account);
    }

    public void track(long account) {
        accounts.computeIfAbsent(account, a -> new Account());
    }

    public void forget(long account) {
        accounts.remove(account);
    }

    private Account account(long account) {
        return accounts.computeIfAbsent(account, a -> new Account());
    }

    /** Checks a new order and, if it passes, reserves its exposure under {@code clOrdId}. */
    public Decision checkNewOrder(long account, long clOrdId, String symbol, Side side, OrdType type, long qty, long price) {
        RiskLimits l = limits(account);
        Account a = account(account);
        synchronized (a) {
            if (l.blocked()) {
                return Decision.BLOCKED;
            }
            if (qty > l.maxOrderQty()) {
                return Decision.MAX_ORDER_QTY;
            }
            if (type != OrdType.MARKET && qty > 0 && price > 0 && qty * price / 10_000 > l.maxNotional()) {
                return Decision.MAX_NOTIONAL;
            }
            if (a.openOrders + 1 > l.maxOpenOrders()) {
                return Decision.MAX_OPEN_ORDERS;
            }
            long pos = a.position.getOrDefault(symbol, 0L);
            long[] exp = a.exposure(symbol);
            boolean breach = side == Side.BUY
                    ? pos + exp[0] + qty > l.maxPosition()
                    : pos - exp[1] - qty < -l.maxPosition();
            if (breach) {
                return Decision.MAX_POSITION;
            }
            if (qty > 0) {
                a.pending.put(clOrdId, new Pending(symbol, side, qty));
                a.addExposure(symbol, side, qty);
                a.openOrders++;
            }
            return Decision.OK;
        }
    }

    /** Replaces are treated like new risk: blocked accounts and oversize quantities are refused. */
    public Decision checkReplace(long account, long newQty) {
        RiskLimits l = limits(account);
        if (l.blocked()) {
            return Decision.BLOCKED;
        }
        return newQty > l.maxOrderQty() ? Decision.MAX_ORDER_QTY : Decision.OK;
    }

    /** Undoes a reservation for an order that never reached the log (Busy). */
    public void release(long account, long clOrdId) {
        Account a = accounts.get(account);
        if (a == null) {
            return;
        }
        synchronized (a) {
            Pending p = a.pending.remove(clOrdId);
            if (p != null) {
                a.addExposure(p.symbol(), p.side(), -p.qty());
                a.openOrders--;
            }
        }
    }

    /** Applies an exec report for {@code account}, in log order. */
    public void onReport(long account, Output o) {
        Account a = accounts.get(account);
        if (a == null) {
            return;
        }
        synchronized (a) {
            switch (o) {
                case Accepted acc -> {
                    Pending p = a.pending.remove(acc.clOrdId());
                    if (p == null) { // e.g. state rebuilt after the order was sent
                        a.addExposure(acc.symbol(), acc.side(), acc.qty());
                        a.openOrders++;
                    }
                    a.live.put(acc.orderId(), new Live(acc.symbol(), acc.side(), acc.qty()));
                }
                case Rejected r -> release(a, r.clOrdId());
                case DuplicateIgnored d -> release(a, d.clOrdId());
                case Fill f -> {
                    Live l = a.live.get(f.orderId());
                    if (l != null) {
                        a.addExposure(l.symbol, l.side, -f.qty());
                        a.position.merge(l.symbol, l.side == Side.BUY ? f.qty() : -f.qty(), Long::sum);
                        l.leaves = f.leavesQty();
                        if (l.leaves == 0) {
                            a.live.remove(f.orderId());
                            a.openOrders--;
                        }
                    }
                }
                case Cancelled c -> {
                    Live l = a.live.remove(c.orderId());
                    if (l != null) {
                        a.addExposure(l.symbol, l.side, -l.leaves);
                        a.openOrders--;
                    }
                }
                case Replaced rep -> {
                    Live l = a.live.get(rep.orderId());
                    if (l != null) {
                        a.addExposure(l.symbol, l.side, rep.leavesQty() - l.leaves);
                        l.leaves = rep.leavesQty();
                    }
                }
                default -> {
                    // market data, digests, cancel rejects: no exposure change
                }
            }
        }
    }

    private static void release(Account a, long clOrdId) {
        Pending p = a.pending.remove(clOrdId);
        if (p != null) {
            a.addExposure(p.symbol(), p.side(), -p.qty());
            a.openOrders--;
        }
    }

    /** Seeds an account from the risk service's snapshot (gateway restart or handover). */
    public void seed(long account, Map<String, Long> positions, Iterable<OpenOrder> openOrders) {
        Account a = new Account();
        a.position.putAll(positions);
        for (OpenOrder o : openOrders) {
            a.live.put(o.orderId(), new Live(o.symbol(), o.side(), o.leaves()));
            a.addExposure(o.symbol(), o.side(), o.leaves());
            a.openOrders++;
        }
        accounts.put(account, a);
    }

    public record OpenOrder(long orderId, String symbol, Side side, long leaves) {
    }

    // ---- Introspection (tests, metrics) ---------------------------------------------------

    public long position(long account, String symbol) {
        Account a = accounts.get(account);
        if (a == null) {
            return 0;
        }
        synchronized (a) {
            return a.position.getOrDefault(symbol, 0L);
        }
    }

    public long exposure(long account, String symbol, Side side) {
        Account a = accounts.get(account);
        if (a == null) {
            return 0;
        }
        synchronized (a) {
            return a.exposure(symbol)[side == Side.BUY ? 0 : 1];
        }
    }

    public long openOrders(long account) {
        Account a = accounts.get(account);
        if (a == null) {
            return 0;
        }
        synchronized (a) {
            return a.openOrders;
        }
    }
}
