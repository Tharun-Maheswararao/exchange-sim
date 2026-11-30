package exsim.mdsvc;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** REST queries: fills, books, feed status. */
@RestController
public class MdController {
    private final JdbcTemplate jdbc;
    private final BookKeeper keeper;
    private final FillsSink fills;

    public MdController(JdbcTemplate jdbc, BookKeeper keeper, FillsSink fills) {
        this.jdbc = jdbc;
        this.keeper = keeper;
        this.fills = fills;
    }

    @GetMapping("/fills")
    public List<Map<String, Object>> fills(@RequestParam long session, @RequestParam(defaultValue = "100") int limit) {
        return jdbc.queryForList("""
                SELECT fill_id, order_id, symbol, side, price, qty, aggressor FROM fills
                WHERE session = ? ORDER BY shard, src_offset, match_seq LIMIT ?""", session, Math.min(limit, 10_000));
    }

    @GetMapping("/books/{symbol}")
    public Map<String, Object> book(@PathVariable String symbol, @RequestParam(defaultValue = "10") int depth) {
        return keeper.books.levels(symbol, depth);
    }

    @GetMapping("/feed")
    public Map<String, Object> feed() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("subscribers", keeper.subscriberCount());
        m.put("framesPublished", keeper.frames.get());
        m.put("conflations", keeper.conflations.get());
        m.put("disconnects", keeper.disconnects.get());
        m.put("restingOrders", keeper.books.orderCount());
        m.put("digestMatches", keeper.books.digestMatches());
        m.put("digestMismatches", keeper.books.digestMismatches());
        m.put("mdOffsets", keeper.offsets());
        m.put("fillsWrittenSinceStart", fills.fillsWritten());
        m.put("maxHeapUsedMb", keeper.maxHeapUsed.get() / (1024 * 1024));
        return m;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of("status", "UP");
    }
}
