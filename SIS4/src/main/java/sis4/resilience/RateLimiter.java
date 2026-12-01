package sis4.resilience;

import java.util.function.LongSupplier;

/** Token bucket: `ratePerSec` sustained, bursts up to `burst`. tryAcquire() never blocks (load shedding, not queueing). */
public final class RateLimiter {
    private final double ratePerSec, burst;
    private final LongSupplier nanoClock;
    private double tokens;
    private long last;

    public RateLimiter(double ratePerSec, double burst, LongSupplier nanoClock) {
        this.ratePerSec = ratePerSec; this.burst = burst; this.nanoClock = nanoClock;
        this.tokens = burst; this.last = nanoClock.getAsLong();
    }
    public RateLimiter(double ratePerSec, double burst) { this(ratePerSec, burst, System::nanoTime); }

    public synchronized boolean tryAcquire() {
        long now = nanoClock.getAsLong();
        tokens = Math.min(burst, tokens + (now - last) / 1e9 * ratePerSec);
        last = now;
        if (tokens >= 1) { tokens -= 1; return true; }
        return false;
    }
}
