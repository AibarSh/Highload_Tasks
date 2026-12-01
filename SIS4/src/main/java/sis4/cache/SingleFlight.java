package sis4.cache;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.LongAdder;

/**
 * Request coalescing (cache-stampede protection): when 500 requests miss the same key at the same moment, ONE of them loads
 * it from the database and the other 499 wait for that result instead of sending 500 identical queries.
 */
public final class SingleFlight<V> {
    private final ConcurrentHashMap<String, CompletableFuture<V>> inflight = new ConcurrentHashMap<>();
    private final LongAdder coalesced = new LongAdder();

    public V get(String key, Callable<V> loader) throws Exception {
        CompletableFuture<V> mine = new CompletableFuture<>();
        CompletableFuture<V> other = inflight.putIfAbsent(key, mine);
        if (other != null) {
            coalesced.increment();
            try {
                return other.get();
            } catch (ExecutionException e) {
                Throwable c = e.getCause();
                if (c instanceof Exception) throw (Exception) c;
                throw e;
            }
        }
        try {
            V v = loader.call();
            mine.complete(v);
            return v;
        } catch (Exception e) {
            mine.completeExceptionally(e);
            throw e;
        } finally {
            inflight.remove(key, mine);
        }
    }

    public long coalescedCalls() { return coalesced.sum(); }
}
