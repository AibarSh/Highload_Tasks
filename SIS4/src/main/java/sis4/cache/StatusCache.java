package sis4.cache;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import sis4.obs.Metrics;
import sis4.resilience.CircuitBreaker;
import sis4.resilience.CircuitOpenException;

/**
 * Cache-aside store for delivery status in Redis.
 *
 *  - Each entry carries its own "cachedAt". It is FRESH for freshMs (+-10 % jitter so keys written together do not all expire
 *    together = no synchronized stampede), after that it is STALE but is kept in Redis for staleTtlSeconds. A stale entry
 *    is not served normally (we re-read the database), but it is the fallback when the database is down (stale-while-error).
 *  - Negative entries ("this id does not exist") are cached briefly so a flood of lookups for unknown ids does not hit the DB.
 *  - Every Redis call goes through a circuit breaker and never throws: a cache failure is a cache MISS, not a request failure.
 */
public final class StatusCache {
    public static final String NOT_FOUND = "NOT_FOUND";

    public record Entry(String status, int attempts, long updatedAtMs, long cachedAtMs) {
        public boolean negative() { return NOT_FOUND.equals(status); }
    }

    private final RespClient redis;
    private final CircuitBreaker breaker;
    private final Metrics metrics;
    private final long freshMs, negFreshMs, staleTtlSeconds;

    public StatusCache(RespClient redis, CircuitBreaker breaker, Metrics metrics, long freshMs, long negFreshMs, long staleTtlSeconds) {
        this.redis = redis; this.breaker = breaker; this.metrics = metrics;
        this.freshMs = freshMs; this.negFreshMs = negFreshMs; this.staleTtlSeconds = staleTtlSeconds;
    }

    private static String key(String id) { return "st:" + id; }

    /** @return the cached entry (fresh or stale) or null on miss / Redis trouble. */
    public Entry peek(String id) {
        try {
            String v = breaker.call(() -> redis.get(key(id)));
            if (v == null) return null;
            String[] p = v.split("\\|", 4);
            return new Entry(p[0], Integer.parseInt(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]));
        } catch (CircuitOpenException e) {
            metrics.inc("sis4_cache_skipped_total");
            return null;
        } catch (Exception e) {
            metrics.inc("sis4_cache_errors_total");
            return null;
        }
    }

    public boolean isFresh(Entry e, long nowMs) {
        long window = e.negative() ? negFreshMs : freshMs;
        long jittered = (long) (window * (0.9 + 0.2 * ThreadLocalRandom.current().nextDouble()));
        return nowMs - e.cachedAtMs() < jittered;
    }

    public void put(String id, String status, int attempts, long updatedAtMs) {
        write(id, status + "|" + attempts + "|" + updatedAtMs + "|" + System.currentTimeMillis());
    }

    public void putNegative(String id) { write(id, NOT_FOUND + "|0|0|" + System.currentTimeMillis()); }

    private void write(String id, String value) {
        try {
            breaker.call(() -> { redis.setPx(key(id), value, staleTtlSeconds * 1000); return null; });
        } catch (CircuitOpenException e) {
            metrics.inc("sis4_cache_skipped_total");
        } catch (Exception e) {
            metrics.inc("sis4_cache_errors_total");
        }
    }

    /** Write-through for the worker: one pipelined round trip for a whole batch of status changes. */
    public void putAll(List<String[]> rows /* id, status, attempts, updatedAtMs */) {
        if (rows.isEmpty()) return;
        long now = System.currentTimeMillis();
        List<Object[]> cmds = new ArrayList<>(rows.size());
        for (String[] r : rows)
            cmds.add(new Object[]{"SET", key(r[0]), r[1] + "|" + r[2] + "|" + r[3] + "|" + now, "PX", staleTtlSeconds * 1000});
        try {
            breaker.call(() -> redis.pipeline(cmds));
        } catch (CircuitOpenException e) {
            metrics.inc("sis4_cache_skipped_total");
        } catch (Exception e) {
            metrics.inc("sis4_cache_errors_total");
        }
    }
}
