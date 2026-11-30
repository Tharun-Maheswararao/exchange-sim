package exsim.risksvc;

import exsim.protocol.RiskLimits;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** REST API of the risk service. */
@RestController
public class RiskController {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate snapshotTx;
    private final ControlProducer control;
    private final PositionsSink sink;
    private final Map<Long, RiskLimits> limits = new ConcurrentHashMap<>();

    public RiskController(JdbcTemplate jdbc, TransactionTemplate tx, ControlProducer control, PositionsSink sink) {
        this.jdbc = jdbc;
        this.snapshotTx = new TransactionTemplate(tx.getTransactionManager());
        this.snapshotTx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.snapshotTx.setReadOnly(true);
        this.control = control;
        this.sink = sink;
    }

    /**
     * Consistent account snapshot for a gateway rebuild (plan 8.2): positions, open orders and
     * the sink offsets they correspond to, read in one repeatable-read transaction.
     */
    @GetMapping("/accounts/{account}")
    public Map<String, Object> account(@PathVariable long account) {
        return snapshotTx.execute(status -> {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("account", account);
            Map<String, Long> offsets = new TreeMap<>();
            jdbc.query("SELECT topic_partition, next_offset FROM sink_offsets WHERE consumer = ?",
                    rs -> {
                        offsets.put(Integer.toString(rs.getInt(1)), rs.getLong(2));
                    }, PositionsSink.CONSUMER);
            body.put("offsets", offsets);
            Map<String, Long> positions = new TreeMap<>();
            jdbc.query("SELECT symbol, qty FROM positions WHERE account = ?",
                    rs -> {
                        positions.put(rs.getString(1), rs.getLong(2));
                    }, account);
            body.put("positions", positions);
            List<Map<String, Object>> open = new ArrayList<>();
            jdbc.query("SELECT order_id, symbol, side, leaves FROM open_orders WHERE account = ? ORDER BY order_id",
                    rs -> {
                        Map<String, Object> o = new LinkedHashMap<>();
                        o.put("orderId", rs.getLong(1));
                        o.put("symbol", rs.getString(2));
                        o.put("side", rs.getString(3));
                        o.put("leaves", rs.getLong(4));
                        open.add(o);
                    }, account);
            body.put("openOrders", open);
            return body;
        });
    }

    @GetMapping("/sink")
    public Map<String, Object> sink() {
        Map<String, Object> body = new LinkedHashMap<>();
        Map<String, Long> offsets = new TreeMap<>();
        jdbc.query("SELECT topic_partition, next_offset FROM sink_offsets WHERE consumer = ?",
                rs -> {
                    offsets.put(Integer.toString(rs.getInt(1)), rs.getLong(2));
                }, PositionsSink.CONSUMER);
        body.put("offsets", offsets);
        body.put("recordsAppliedSinceStart", sink.applied());
        return body;
    }

    public record LimitsBody(long maxOrderQty, long maxNotional, long maxOpenOrders, long maxPosition, boolean blocked) {
    }

    @PutMapping("/limits/{account}")
    public Map<String, Object> setLimits(@PathVariable long account, @RequestBody LimitsBody b) {
        RiskLimits l = new RiskLimits(b.maxOrderQty(), b.maxNotional(), b.maxOpenOrders(), b.maxPosition(), b.blocked());
        control.publishLimits(account, l);
        limits.put(account, l);
        return Map.of("account", account, "limits", l.toString());
    }

    @PostMapping("/kill/{account}")
    public Map<String, Object> kill(@PathVariable long account) {
        control.kill(account, limits.getOrDefault(account, RiskLimits.REPLAY_PROFILE));
        limits.compute(account, (k, v) -> (v == null ? RiskLimits.REPLAY_PROFILE : v).withBlocked(true));
        return Map.of("account", account, "blocked", true, "massCancel", "written to every shard");
    }

    @PostMapping("/halt/{symbol}")
    public Map<String, Object> halt(@PathVariable String symbol) {
        control.halt(symbol, true);
        return Map.of("symbol", symbol, "halted", true);
    }

    @PostMapping("/resume/{symbol}")
    public Map<String, Object> resume(@PathVariable String symbol) {
        control.halt(symbol, false);
        return Map.of("symbol", symbol, "halted", false);
    }

    @PostMapping("/end-of-day")
    public Map<String, Object> endOfDay() {
        control.endOfDay();
        return Map.of("endOfDay", "written to every shard");
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of("status", "UP");
    }
}
