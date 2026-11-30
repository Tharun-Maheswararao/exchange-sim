package exsim.node;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/** Serves the latest {@link Status} snapshot. Never touches engine state directly. */
final class StatusServer implements AutoCloseable {
    private final HttpServer server;
    private final AtomicReference<Status> current;

    StatusServer(int port, AtomicReference<Status> current) throws IOException {
        this.current = current;
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/status", ex -> respond(ex, "application/json", Status::toJson));
        server.createContext("/digests", ex -> respond(ex, "application/json", Status::toDigestsJson));
        server.createContext("/metrics", ex -> respond(ex, "text/plain; version=0.0.4", Status::toPrometheus));
        server.setExecutor(Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "status-http");
            t.setDaemon(true);
            return t;
        }));
        server.start();
    }

    private void respond(HttpExchange ex, String type, Function<Status, String> render) throws IOException {
        Status s = current.get();
        byte[] body = (s == null ? "{}" : render.apply(s)).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.sendResponseHeaders(s == null ? 503 : 200, body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
