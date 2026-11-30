package exsim.gateway;

import exsim.core.model.Side;
import exsim.risk.RiskBook;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Fetches an account's positions, open orders and the sink offsets they correspond to from
 * the risk service (GET /accounts/{id}). Used when a gateway takes an account over.
 */
final class RiskSnapshotClient {

    record Snapshot(Map<Integer, Long> offsets, Map<String, Long> positions, List<RiskBook.OpenOrder> openOrders) {
    }

    private static final Pattern OBJECT = Pattern.compile("\"%s\":\\{([^}]*)}");
    private static final Pattern PAIR = Pattern.compile("\"([^\"]+)\":(-?\\d+)");
    private static final Pattern ORDER = Pattern.compile(
            "\\{\"orderId\":(\\d+),\"symbol\":\"([^\"]+)\",\"side\":\"([BS])\",\"leaves\":(\\d+)}");

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final String baseUrl;

    RiskSnapshotClient(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    Optional<Snapshot> fetch(long account) {
        try {
            HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/accounts/" + account))
                    .timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                return Optional.empty();
            }
            return Optional.of(parse(resp.body()));
        } catch (java.io.IOException e) {
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

    static Snapshot parse(String json) {
        Map<Integer, Long> offsets = new HashMap<>();
        pairs(json, "offsets").forEach((k, v) -> offsets.put(Integer.parseInt(k), v));
        Map<String, Long> positions = pairs(json, "positions");
        List<RiskBook.OpenOrder> open = new ArrayList<>();
        Matcher m = ORDER.matcher(json);
        while (m.find()) {
            open.add(new RiskBook.OpenOrder(Long.parseLong(m.group(1)), m.group(2),
                    m.group(3).equals("B") ? Side.BUY : Side.SELL, Long.parseLong(m.group(4))));
        }
        return new Snapshot(offsets, positions, open);
    }

    private static Map<String, Long> pairs(String json, String field) {
        Map<String, Long> out = new HashMap<>();
        Matcher obj = Pattern.compile(String.format(OBJECT.pattern(), field)).matcher(json);
        if (obj.find()) {
            Matcher p = PAIR.matcher(obj.group(1));
            while (p.find()) {
                out.put(p.group(1), Long.parseLong(p.group(2)));
            }
        }
        return out;
    }
}
