package sis4;

import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import sis4.api.NotificationApi;
import sis4.api.RpcMetricsInterceptor;
import sis4.bus.EventBus;
import sis4.bus.EventBusFactory;
import sis4.cache.RespClient;
import sis4.cache.StatusCache;
import sis4.db.Db;
import sis4.obs.AdminServer;
import sis4.obs.Metrics;
import sis4.resilience.Bulkhead;
import sis4.resilience.CircuitBreaker;
import sis4.resilience.RateLimiter;
import sis4.worker.Provider;
import sis4.worker.SimulatedProvider;
import sis4.worker.Worker;

/** Wires everything. MODE=api (gRPC front door), worker (queue consumer + retry scheduler) or all (both, used by tests/dev). */
public final class App implements AutoCloseable {
    private final Config cfg;
    private final Metrics metrics = new Metrics();
    private final String mode;
    private final RespClient redis;
    private final Db db;
    private final EventBus bus;
    private final StatusCache cache;
    private final CircuitBreaker redisBreaker, dbBreaker, busBreaker, providerBreaker;
    private final SimulatedProvider provider;
    private final ExecutorService grpcExecutor;
    private Server grpc;
    private Worker worker;
    private AdminServer admin;
    private volatile boolean ready;

    public App(Config cfg) throws Exception {
        this.cfg = cfg;
        this.mode = cfg.str("MODE", "all");
        boolean api = !mode.equals("worker"), work = !mode.equals("api");

        redis = new RespClient(cfg.str("REDIS_HOST", "127.0.0.1"), cfg.integer("REDIS_PORT", 6379), cfg.integer("REDIS_POOL", 64),
                cfg.integer("REDIS_CONNECT_TIMEOUT_MS", 200), cfg.integer("REDIS_TIMEOUT_MS", 300), cfg.integer("REDIS_BORROW_TIMEOUT_MS", 100));
        db = new Db(cfg);
        try { db.initSchema(); }
        catch (Exception e) { System.err.println("schema init skipped: " + e); }

        redisBreaker = breaker("redis", e -> !(e instanceof RespClient.PoolExhaustedException));
        dbBreaker = breaker("db", e -> true);
        busBreaker = breaker("bus", e -> !(e instanceof RespClient.PoolExhaustedException || (e.getCause() instanceof RespClient.PoolExhaustedException)));
        providerBreaker = breaker("provider", e -> !(e instanceof Provider.ProviderException pe && pe.permanent));   // a rejected recipient is not an outage
        cache = new StatusCache(redis, redisBreaker, metrics, cfg.lng("CACHE_FRESH_MS", 10_000), cfg.lng("CACHE_NEG_MS", 1_000), cfg.lng("CACHE_STALE_TTL_S", 3600));
        bus = EventBusFactory.create(cfg, redis);
        provider = new SimulatedProvider(cfg.lng("PROVIDER_LATENCY_MS", 20), cfg.lng("PROVIDER_JITTER_MS", 10),
                cfg.dbl("PROVIDER_FAIL_RATE", 0.0), cfg.dbl("PROVIDER_PERMANENT_SHARE", 0.05));

        Bulkhead busBulkhead = new Bulkhead("bus", cfg.integer("BUS_BULKHEAD", 128), cfg.lng("BUS_BULKHEAD_WAIT_MS", 50));
        Bulkhead dbBulkhead = new Bulkhead("db", cfg.integer("DB_BULKHEAD", cfg.integer("DB_POOL_SIZE", 16)), cfg.lng("DB_BULKHEAD_WAIT_MS", 200));
        registerGauges(busBulkhead, dbBulkhead);

        int maxInflight = cfg.integer("MAX_INFLIGHT", 256);
        grpcExecutor = Executors.newFixedThreadPool(maxInflight + 8, r -> { Thread t = new Thread(r, "grpc-app"); t.setDaemon(true); return t; });
        if (api) {
            double rps = cfg.dbl("RATE_LIMIT_RPS", 0);
            RateLimiter limiter = rps > 0 ? new RateLimiter(rps, Math.max(1, rps / 10)) : null;
            NotificationApi svc = new NotificationApi(cfg, metrics, db, bus, cache, redis, redisBreaker, dbBreaker, busBreaker, busBulkhead, dbBulkhead, limiter);
            grpc = NettyServerBuilder.forAddress(new InetSocketAddress(cfg.integer("GRPC_PORT", 50051)))
                    .executor(grpcExecutor).intercept(new RpcMetricsInterceptor(metrics)).addService(svc).build().start();
        }
        if (work) {
            worker = new Worker(cfg, metrics, db, bus, cache, dbBreaker, providerBreaker, provider);
            worker.start();
        }
        admin = new AdminServer(cfg, metrics, () -> ready, work ? provider : null);
        ready = true;
        System.out.println("sis4 started mode=" + mode + " grpc=" + (grpc == null ? "-" : grpc.getPort()) + " admin=" + admin.port());
    }

    private CircuitBreaker breaker(String name, java.util.function.Predicate<Throwable> countsAsFailure) {
        boolean on = cfg.bool("BREAKER_ENABLED", true);        // off = threshold 2.0 can never be reached: ablation switch for experiments
        return new CircuitBreaker(name, cfg.integer("BREAKER_WINDOW", 50), cfg.integer("BREAKER_MIN_CALLS", 20), on ? cfg.dbl("BREAKER_THRESHOLD", 0.5) : 2.0,
                cfg.lng("BREAKER_OPEN_MS", 5000), cfg.integer("BREAKER_PROBES", 3), System::currentTimeMillis, countsAsFailure);
    }

    private void registerGauges(Bulkhead busB, Bulkhead dbB) {
        for (CircuitBreaker b : new CircuitBreaker[]{redisBreaker, dbBreaker, busBreaker, providerBreaker}) {
            String n = b.name();
            metrics.gauge("sis4_breaker_state{name=\"" + n + "\"}", () -> (double) b.state().ordinal() == 0 ? 0.0 : b.state() == CircuitBreaker.State.OPEN ? 2.0 : 1.0);
            metrics.gauge("sis4_breaker_rejected_total{name=\"" + n + "\"}", () -> (double) b.rejectedCalls());
            metrics.gauge("sis4_breaker_opened_total{name=\"" + n + "\"}", () -> (double) b.timesOpened());
        }
        metrics.gauge("sis4_bulkhead_in_use{name=\"db\"}", () -> (double) dbB.inUse());
        metrics.gauge("sis4_bulkhead_rejected_total{name=\"db\"}", () -> (double) dbB.rejectedCalls());
        metrics.gauge("sis4_bulkhead_in_use{name=\"bus\"}", () -> (double) busB.inUse());
        metrics.gauge("sis4_bulkhead_rejected_total{name=\"bus\"}", () -> (double) busB.rejectedCalls());
        metrics.gauge("sis4_db_pool_active", () -> (double) db.poolActive());
        metrics.gauge("sis4_db_pool_waiting", () -> (double) db.poolWaiting());
        metrics.gauge("sis4_db_pool_max", () -> (double) db.poolMax());
        metrics.gauge("sis4_queue_backlog", () -> (double) bus.backlog(cfg.str("TOPIC", "notification-events"), cfg.str("GROUP", "workers")));
        metrics.gauge("sis4_provider_calls_total", () -> (double) provider.calls());
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        metrics.gauge("sis4_process_cpu_seconds_total", () -> os.getProcessCpuTime() / 1e9);
        metrics.gauge("sis4_jvm_heap_used_bytes", () -> (double) (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()));
        metrics.gauge("sis4_jvm_threads", () -> (double) ManagementFactory.getThreadMXBean().getThreadCount());
    }

    public int grpcPort() { return grpc == null ? -1 : grpc.getPort(); }
    public int adminPort() { return admin.port(); }
    public Metrics metrics() { return metrics; }
    public SimulatedProvider provider() { return provider; }
    public RespClient redis() { return redis; }
    public Db db() { return db; }

    /** Kubernetes-style shutdown: fail readiness first (let the load balancer stop sending), then drain in-flight RPCs, then stop. */
    public void drainAndClose(long drainMs, long graceMs) {
        ready = false;
        try { Thread.sleep(drainMs); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        if (grpc != null) {
            grpc.shutdown();
            try { grpc.awaitTermination(graceMs, TimeUnit.MILLISECONDS); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }
        close();
    }

    @Override
    public void close() {
        ready = false;
        if (grpc != null) grpc.shutdownNow();
        if (worker != null) worker.close();
        bus.close();
        if (admin != null) admin.close();
        grpcExecutor.shutdownNow();
        db.close();
        redis.close();
    }
}
