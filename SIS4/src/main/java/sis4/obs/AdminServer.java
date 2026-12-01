package sis4.obs;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import sis4.Config;
import sis4.worker.SimulatedProvider;

/** /livez (process is up), /readyz (may receive traffic), /metrics (Prometheus text), /chaos (fault injection, off by default). */
public final class AdminServer implements AutoCloseable {
    private final HttpServer server;

    public AdminServer(Config cfg, Metrics metrics, BooleanSupplier ready, SimulatedProvider provider) throws IOException {
        server = HttpServer.create(new InetSocketAddress(cfg.integer("ADMIN_PORT", 9090)), 0);
        server.setExecutor(Executors.newFixedThreadPool(2, r -> { Thread t = new Thread(r, "admin"); t.setDaemon(true); return t; }));
        server.createContext("/livez", ex -> reply(ex, 200, "ok\n"));
        server.createContext("/readyz", ex -> reply(ex, ready.getAsBoolean() ? 200 : 503, ready.getAsBoolean() ? "ready\n" : "not ready\n"));
        server.createContext("/metrics", ex -> reply(ex, 200, metrics.render()));
        if (cfg.bool("CHAOS_ENABLED", false)) {
            server.createContext("/chaos", ex -> {
                if (provider == null) { reply(ex, 404, "no provider in this mode\n"); return; }
                Map<String, String> q = query(ex.getRequestURI().getRawQuery());
                try {
                    long lat = q.containsKey("provider_latency_ms") ? Long.parseLong(q.get("provider_latency_ms")) : -1;
                    double fail = q.containsKey("provider_fail") ? Double.parseDouble(q.get("provider_fail")) : -1;
                    provider.configure(lat >= 0 ? lat : cfg.lng("PROVIDER_LATENCY_MS", 20), fail >= 0 ? fail : 0.0);
                    reply(ex, 200, "provider latency=" + lat + " fail=" + fail + "\n");
                } catch (NumberFormatException e) { reply(ex, 400, "bad number\n"); }
            });
        }
        server.start();
    }

    public int port() { return server.getAddress().getPort(); }

    private static Map<String, String> query(String q) {
        Map<String, String> m = new HashMap<>();
        if (q == null) return m;
        for (String kv : q.split("&")) { int i = kv.indexOf('='); if (i > 0) m.put(kv.substring(0, i), kv.substring(i + 1)); }
        return m;
    }

    private static void reply(HttpExchange ex, int code, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "text/plain; version=0.0.4");
        ex.sendResponseHeaders(code, b.length);
        try (var os = ex.getResponseBody()) { os.write(b); }
    }

    @Override public void close() { server.stop(0); }
}
