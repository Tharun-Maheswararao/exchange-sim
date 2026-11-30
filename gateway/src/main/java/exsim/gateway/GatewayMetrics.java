package exsim.gateway;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/** Gateway counters and gauges on /metrics (Prometheus) and /status (JSON). */
final class GatewayMetrics implements AutoCloseable {
    final AtomicLong ordersAppended = new AtomicLong();
    final AtomicLong busy = new AtomicLong();
    final AtomicLong riskRejected = new AtomicLong();
    final AtomicLong readPauses = new AtomicLong();
    final AtomicLong logonsRejected = new AtomicLong();
    final AtomicLong accountsLost = new AtomicLong();
    private HttpServer server;

    void serve(int port, String gatewayId, Supplier<Map<String, Long>> gauges) throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/metrics", ex -> {
            StringBuilder b = new StringBuilder();
            String l = "{gateway=\"" + gatewayId + "\"}";
            counters().forEach((k, v) -> b.append("gateway_").append(k).append("_total").append(l).append(' ')
                    .append(v).append('\n'));
            gauges.get().forEach((k, v) -> b.append("gateway_").append(k).append(l).append(' ').append(v).append('\n'));
            b.append(StageLatency.GLOBAL.prometheus(gatewayId));
            respond(ex.getResponseBody(), ex, "text/plain; version=0.0.4", b.toString());
        });
        server.createContext("/stages", ex -> respond(ex.getResponseBody(), ex, "application/json",
                StageLatency.GLOBAL.json()));
        server.createContext("/status", ex -> {
            StringBuilder b = new StringBuilder("{\"gateway\":\"").append(gatewayId).append('"');
            counters().forEach((k, v) -> b.append(",\"").append(k).append("\":").append(v));
            gauges.get().forEach((k, v) -> b.append(",\"").append(k).append("\":").append(v));
            respond(ex.getResponseBody(), ex, "application/json", b.append('}').toString());
        });
        server.setExecutor(Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "gateway-metrics");
            t.setDaemon(true);
            return t;
        }));
        server.start();
    }

    private Map<String, Long> counters() {
        return Map.of("orders_appended", ordersAppended.get(), "busy", busy.get(), "risk_rejected", riskRejected.get(),
                "read_pauses", readPauses.get(), "logons_rejected", logonsRejected.get(),
                "accounts_lost", accountsLost.get());
    }

    private static void respond(OutputStream body, com.sun.net.httpserver.HttpExchange ex, String type, String text)
            throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.sendResponseHeaders(200, bytes.length);
        try (body) {
            body.write(bytes);
        }
    }

    @Override
    public void close() {
        if (server != null) {
            server.stop(0);
        }
    }
}
