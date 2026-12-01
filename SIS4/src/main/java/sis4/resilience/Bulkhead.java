package sis4.resilience;

import java.util.concurrent.Callable;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Concurrency limit per dependency. If the database is slow, at most `permits` threads can be stuck on it; the rest of the
 * threads still serve requests that do not need it (cache hits, writes to the queue). Without it, one slow dependency
 * eventually occupies EVERY thread and the whole service looks dead.
 */
public final class Bulkhead {
    private final String name;
    private final Semaphore sem;
    private final int permits;
    private final long maxWaitMillis;
    private final AtomicLong rejected = new AtomicLong();

    public Bulkhead(String name, int permits, long maxWaitMillis) {
        this.name = name; this.permits = permits; this.sem = new Semaphore(permits); this.maxWaitMillis = maxWaitMillis;
    }

    public <T> T call(Callable<T> c) throws Exception {
        boolean ok;
        try {
            ok = sem.tryAcquire(maxWaitMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        }
        if (!ok) { rejected.incrementAndGet(); throw new BulkheadFullException(name); }
        try { return c.call(); } finally { sem.release(); }
    }

    public int inUse() { return permits - sem.availablePermits(); }
    public long rejectedCalls() { return rejected.get(); }
}
