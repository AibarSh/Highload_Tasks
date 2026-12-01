package sis4.worker;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import notification.v1.SubmitEventRequest;
import sis4.Config;
import sis4.bus.EventBus;
import sis4.cache.StatusCache;
import sis4.db.Db;
import sis4.obs.Metrics;
import sis4.resilience.CircuitBreaker;
import sis4.resilience.CircuitOpenException;
import sis4.resilience.Retry;

/**
 * Asynchronous consumer: queue -> DB (idempotent batch insert) -> provider (bulkhead + breaker + retry) -> DB status -> cache.
 * Delivery is at-least-once: a batch is acknowledged only after all of it was stored; a crash re-delivers it, the DB insert
 * (ON CONFLICT DO NOTHING) and the stillQueued() check make the redelivery harmless (a provider call MAY repeat after a crash
 * between "provider ok" and "status stored" - the classic at-least-once window, which a provider-side idempotency key closes).
 */
public final class Worker implements AutoCloseable {
    private enum Outcome { SENT, RETRY, FAILED, PARKED }

    private final Config cfg;
    private final Metrics metrics;
    private final Db db;
    private final EventBus bus;
    private final StatusCache cache;
    private final CircuitBreaker dbBreaker, providerBreaker;
    private final Provider provider;
    private final String topic, dlq;
    private final int maxAttempts;
    private final Retry.Policy inProc = new Retry.Policy(2, 20, 100, 2.0);
    private final ExecutorService pool;
    private EventBus.Subscription sub;
    private Thread retryThread;
    private volatile boolean stop;

    public Worker(Config cfg, Metrics metrics, Db db, EventBus bus, StatusCache cache,
                  CircuitBreaker dbBreaker, CircuitBreaker providerBreaker, Provider provider) {
        this.cfg = cfg; this.metrics = metrics; this.db = db; this.bus = bus; this.cache = cache;
        this.dbBreaker = dbBreaker; this.providerBreaker = providerBreaker; this.provider = provider;
        this.topic = cfg.str("TOPIC", "notification-events");
        this.dlq = topic + ".dlq";
        this.maxAttempts = cfg.integer("MAX_DELIVERY_ATTEMPTS", 5);
        this.pool = Executors.newFixedThreadPool(cfg.integer("PROVIDER_CONCURRENCY", 32), r -> {
            Thread t = new Thread(r, "provider-call"); t.setDaemon(true); return t;
        });
    }

    public void start() {
        String consumer = cfg.str("HOSTNAME", "worker") + "-" + ProcessHandle.current().pid();
        sub = bus.subscribe(topic, cfg.str("GROUP", "workers"), consumer, cfg.integer("WORKER_BATCH", 100), this::handleBatch);
        retryThread = new Thread(this::retryLoop, "retry-scheduler");
        retryThread.setDaemon(true);
        retryThread.start();
    }

    // ------------------------------------------------------------------ queue consumer
    private void handleBatch(List<EventBus.Message> batch) throws Exception {
        List<Db.Delivery> parsed = new ArrayList<>(batch.size());
        for (EventBus.Message m : batch) {
            try {
                SubmitEventRequest r = SubmitEventRequest.parseFrom(m.value());
                parsed.add(new Db.Delivery(r.getEventId(), r.getRecipientId(), r.getChannelValue(), r.getTemplateId(), m.value(), 0));
            } catch (Exception poison) {
                bus.publish(dlq, m.key(), m.value() == null ? new byte[0] : m.value());   // poison message: park it, keep going
                metrics.inc("sis4_worker_dlq_total");
            }
        }
        if (parsed.isEmpty()) return;
        long t0 = System.nanoTime();
        dbBreaker.call(() -> { db.insertBatch(parsed); return null; });
        List<String> ids = new ArrayList<>(parsed.size());
        for (Db.Delivery d : parsed) ids.add(d.eventId());
        Set<String> queued = dbBreaker.call(() -> db.stillQueued(ids));
        List<Db.Delivery> todo = new ArrayList<>();
        for (Db.Delivery d : parsed) if (queued.contains(d.eventId())) todo.add(d);
        metrics.inc("sis4_worker_skipped_redelivered_total", parsed.size() - todo.size());
        processAndStore(todo);
        metrics.histogram("sis4_worker_batch_ms").observeMs((System.nanoTime() - t0) / 1e6);
    }

    // ------------------------------------------------------------------ retry scheduler (rows whose time has come)
    private void retryLoop() {
        long pollMs = cfg.lng("RETRY_POLL_MS", 500), lease = cfg.lng("RETRY_LEASE_MS", 30_000);
        int limit = cfg.integer("RETRY_BATCH", 100);
        while (!stop) {
            try {
                // While the provider breaker is OPEN there is no point claiming rows only to park them again (measured: ~200k pointless
                // row updates during a 60 s outage). Wait until the breaker lets probes through.
                if (providerBreaker.state() == CircuitBreaker.State.OPEN) { Thread.sleep(pollMs); continue; }
                List<Db.Delivery> due = dbBreaker.call(() -> db.claimDueRetries(limit, lease));
                if (!due.isEmpty()) { metrics.inc("sis4_worker_retry_claimed_total", due.size()); processAndStore(due); continue; }
            } catch (CircuitOpenException ignored) {
            } catch (Exception e) { metrics.inc("sis4_worker_retry_errors_total"); }
            try { Thread.sleep(pollMs); } catch (InterruptedException e) { return; }
        }
    }

    // ------------------------------------------------------------------ shared pipeline
    private void processAndStore(List<Db.Delivery> list) throws Exception {
        if (list.isEmpty()) return;
        List<Future<Db.Update>> fs = new ArrayList<>(list.size());
        for (Db.Delivery d : list) fs.add(pool.submit(() -> deliver(d)));
        List<Db.Update> ups = new ArrayList<>(list.size());
        for (Future<Db.Update> f : fs) ups.add(f.get());
        dbBreaker.call(() -> { db.applyUpdates(ups); return null; });
        long now = System.currentTimeMillis();
        List<String[]> rows = new ArrayList<>(ups.size());
        for (Db.Update u : ups) rows.add(new String[]{u.eventId(), u.status(), Integer.toString(u.attempts()), Long.toString(now)});
        cache.putAll(rows);                         // write-through: the next status read is a cache hit
    }

    private Db.Update deliver(Db.Delivery d) {
        Outcome o; String providerId = null; int attempts = d.attempts();
        try {
            if (providerBreaker.state() == CircuitBreaker.State.OPEN) throw new CircuitOpenException("provider");
            providerId = providerBreaker.call(() ->
                    Retry.run(inProc, System.nanoTime() + 2_000_000_000L, () -> provider.send(d),
                            e -> !(e instanceof Provider.ProviderException pe && pe.permanent)));
            o = Outcome.SENT;
        } catch (CircuitOpenException e) {
            o = Outcome.PARKED;                                        // provider known to be down: do not even try, do not burn an attempt
        } catch (Provider.ProviderException e) {
            attempts++;
            o = e.permanent || attempts >= maxAttempts ? Outcome.FAILED : Outcome.RETRY;
        } catch (Exception e) {
            attempts++;
            o = attempts >= maxAttempts ? Outcome.FAILED : Outcome.RETRY;
        }
        switch (o) {
            case SENT -> { metrics.inc("sis4_worker_sent_total"); return new Db.Update(d.eventId(), "sent", attempts + 1, providerId, null); }
            case FAILED -> {
                metrics.inc("sis4_worker_failed_total");
                try { bus.publish(dlq, d.eventId(), d.payload()); metrics.inc("sis4_worker_dlq_total"); } catch (Exception ignored) { }
                return new Db.Update(d.eventId(), "failed", attempts, null, null);
            }
            case PARKED -> {
                metrics.inc("sis4_worker_parked_total");
                return new Db.Update(d.eventId(), "retry", attempts, null, System.currentTimeMillis() + 1000 + ThreadLocalRandom.current().nextLong(1000));
            }
            default -> {
                metrics.inc("sis4_worker_retry_scheduled_total");
                double base = Math.min(60_000, 2000 * Math.pow(2, attempts - 1));
                long delay = (long) (base * (0.75 + 0.5 * ThreadLocalRandom.current().nextDouble()));
                return new Db.Update(d.eventId(), "retry", attempts, null, System.currentTimeMillis() + delay);
            }
        }
    }

    @Override
    public void close() {
        stop = true;
        if (sub != null) sub.close();
        if (retryThread != null) retryThread.interrupt();
        pool.shutdownNow();
    }
}
