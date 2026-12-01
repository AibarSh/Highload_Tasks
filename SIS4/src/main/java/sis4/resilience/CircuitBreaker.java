package sis4.resilience;

import java.util.concurrent.Callable;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Count-based sliding-window circuit breaker.
 *
 *   CLOSED    -- failure rate over the last `window` calls >= threshold (and >= minCalls seen) --> OPEN
 *   OPEN      -- rejects instantly for `openMillis` --> HALF_OPEN
 *   HALF_OPEN -- lets `probes` trial calls through; all succeed --> CLOSED, any fails --> OPEN again
 *
 * Purpose: when a dependency is down or slow, stop sending it traffic (protects it, and protects OUR threads from piling up
 * on timeouts) and fail fast so callers can use a fallback.
 */
public final class CircuitBreaker {
    public enum State { CLOSED, OPEN, HALF_OPEN }

    private final String name;
    private final int window, minCalls, probes;
    private final double threshold;
    private final long openMillis;
    private final LongSupplier clock;
    private final Predicate<Throwable> countsAsFailure;

    private final boolean[] ring;
    private int idx, filled, failures;
    private State state = State.CLOSED;
    private long openedAt;
    private int probesInFlight, probeSuccesses;
    private long rejected, opened;

    public CircuitBreaker(String name, int window, int minCalls, double threshold, long openMillis, int probes,
                          LongSupplier clockMillis, Predicate<Throwable> countsAsFailure) {
        this.name = name; this.window = window; this.minCalls = minCalls; this.threshold = threshold;
        this.openMillis = openMillis; this.probes = probes; this.clock = clockMillis; this.countsAsFailure = countsAsFailure;
        this.ring = new boolean[window];
    }

    public CircuitBreaker(String name, int window, int minCalls, double threshold, long openMillis, int probes) {
        this(name, window, minCalls, threshold, openMillis, probes, System::currentTimeMillis, t -> true);
    }

    public synchronized boolean tryAcquire() {
        if (state == State.OPEN) {
            if (clock.getAsLong() - openedAt >= openMillis) { state = State.HALF_OPEN; probesInFlight = 0; probeSuccesses = 0; }
            else { rejected++; return false; }
        }
        if (state == State.HALF_OPEN) {
            if (probesInFlight < probes) { probesInFlight++; return true; }
            rejected++;
            return false;
        }
        return true;
    }

    public synchronized void onSuccess() {
        if (state == State.HALF_OPEN) {
            probesInFlight--; probeSuccesses++;
            if (probeSuccesses >= probes) { state = State.CLOSED; reset(); }
        } else if (state == State.CLOSED) {
            record(false);
        }
    }

    public synchronized void onFailure() {
        if (state == State.HALF_OPEN) {
            open();
        } else if (state == State.CLOSED) {
            record(true);
            if (filled >= minCalls && (double) failures / filled >= threshold) open();
        }
    }

    public <T> T call(Callable<T> c) throws Exception {
        if (!tryAcquire()) throw new CircuitOpenException(name);
        try {
            T r = c.call();
            onSuccess();
            return r;
        } catch (Exception e) {
            if (countsAsFailure.test(e)) onFailure(); else onSuccess();   // e.g. NOT_FOUND is a normal answer, not a dependency failure
            throw e;
        }
    }

    private void record(boolean failure) {
        if (filled == window && ring[idx]) failures--;
        ring[idx] = failure;
        if (failure) failures++;
        idx = (idx + 1) % window;
        if (filled < window) filled++;
    }

    private void open() { state = State.OPEN; openedAt = clock.getAsLong(); opened++; probesInFlight = 0; probeSuccesses = 0; }
    private void reset() { idx = 0; filled = 0; failures = 0; java.util.Arrays.fill(ring, false); }

    public synchronized State state() {
        if (state == State.OPEN && clock.getAsLong() - openedAt >= openMillis) return State.HALF_OPEN; // would transition on next call
        return state;
    }
    public synchronized long rejectedCalls() { return rejected; }
    public synchronized long timesOpened() { return opened; }
    public String name() { return name; }
}
