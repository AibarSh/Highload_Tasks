package sis4;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import sis4.resilience.*;

class ResilienceTest {
    private static CircuitBreaker breaker(AtomicLong clock) { return new CircuitBreaker("t", 10, 4, 0.5, 1000, 2, clock::get, e -> true); }
    private static void fail(CircuitBreaker b) { assertThrows(IOException.class, () -> b.call(() -> { throw new IOException("x"); })); }
    private static void succeed(CircuitBreaker b) throws Exception { b.call(() -> "ok"); }

    @Test void breakerStaysClosedBelowMinCalls() { var b = breaker(new AtomicLong()); for (int i = 0; i < 3; i++) fail(b); assertEquals(CircuitBreaker.State.CLOSED, b.state()); }
    @Test void breakerOpensWhenFailureRateReachesThreshold() throws Exception { var b = breaker(new AtomicLong()); succeed(b); succeed(b); fail(b); fail(b); assertEquals(CircuitBreaker.State.OPEN, b.state()); }
    @Test void openBreakerRejectsWithoutCallingTheDependency() {
        var b = breaker(new AtomicLong()); for (int i = 0; i < 4; i++) fail(b);
        AtomicInteger calls = new AtomicInteger();
        assertThrows(CircuitOpenException.class, () -> b.call(() -> { calls.incrementAndGet(); return 1; }));
        assertEquals(0, calls.get()); assertEquals(1, b.rejectedCalls());
    }
    @Test void breakerGoesHalfOpenAfterTimeoutAndClosesAfterSuccessfulProbes() throws Exception {
        var clock = new AtomicLong(); var b = breaker(clock); for (int i = 0; i < 4; i++) fail(b);
        clock.addAndGet(1000); assertEquals(CircuitBreaker.State.HALF_OPEN, b.state());
        succeed(b); succeed(b); assertEquals(CircuitBreaker.State.CLOSED, b.state());
    }
    @Test void failedProbeReopensTheBreaker() {
        var clock = new AtomicLong(); var b = breaker(clock); for (int i = 0; i < 4; i++) fail(b);
        clock.addAndGet(1000); fail(b); assertEquals(CircuitBreaker.State.OPEN, b.state()); assertEquals(2, b.timesOpened());
    }
    @Test void onlyLimitedProbesAreAdmittedWhileHalfOpen() {
        var clock = new AtomicLong(); var b = breaker(clock); for (int i = 0; i < 4; i++) fail(b);
        clock.addAndGet(1000);
        assertTrue(b.tryAcquire()); assertTrue(b.tryAcquire()); assertFalse(b.tryAcquire());
    }
    @Test void exceptionsThatAreNotDependencyFailuresDoNotOpenTheBreaker() {
        var b = new CircuitBreaker("t", 10, 4, 0.5, 1000, 2, System::currentTimeMillis, e -> !(e instanceof IllegalArgumentException));
        for (int i = 0; i < 20; i++) assertThrows(IllegalArgumentException.class, () -> b.call(() -> { throw new IllegalArgumentException(); }));
        assertEquals(CircuitBreaker.State.CLOSED, b.state());
    }
    @Test void bulkheadRejectsBeyondItsPermitsAndReleasesAfterwards() throws Exception {
        Bulkhead bh = new Bulkhead("b", 2, 10);
        CountDownLatch in = new CountDownLatch(2), release = new CountDownLatch(1);
        for (int i = 0; i < 2; i++) new Thread(() -> { try { bh.call(() -> { in.countDown(); release.await(); return 1; }); } catch (Exception ignored) { } }).start();
        in.await();
        assertEquals(2, bh.inUse());
        assertThrows(BulkheadFullException.class, () -> bh.call(() -> 1));
        release.countDown(); Thread.sleep(100);
        assertEquals(0, bh.inUse()); assertEquals(1, (int) bh.call(() -> 1));
    }
    @Test void bulkheadReleasesPermitWhenCallThrows() {
        Bulkhead bh = new Bulkhead("b", 1, 10);
        assertThrows(IOException.class, () -> bh.call(() -> { throw new IOException(); }));
        assertEquals(0, bh.inUse());
    }
    @Test void retrySucceedsAfterTransientFailures() throws Exception {
        AtomicInteger n = new AtomicInteger();
        String r = Retry.run(new Retry.Policy(5, 1, 5, 2), System.nanoTime() + 5_000_000_000L, () -> { if (n.incrementAndGet() < 3) throw new IOException(); return "ok"; }, e -> true);
        assertEquals("ok", r); assertEquals(3, n.get());
    }
    @Test void retryDoesNotRepeatNonRetryableErrors() {
        AtomicInteger n = new AtomicInteger();
        assertThrows(IllegalStateException.class, () -> Retry.run(new Retry.Policy(5, 1, 5, 2), System.nanoTime() + 5_000_000_000L, () -> { n.incrementAndGet(); throw new IllegalStateException(); }, e -> e instanceof IOException));
        assertEquals(1, n.get());
    }
    @Test void retryStopsAtMaxAttempts() {
        AtomicInteger n = new AtomicInteger();
        assertThrows(IOException.class, () -> Retry.run(new Retry.Policy(4, 1, 2, 2), System.nanoTime() + 5_000_000_000L, () -> { n.incrementAndGet(); throw new IOException(); }, e -> true));
        assertEquals(4, n.get());
    }
    @Test void retryNeverSleepsPastTheDeadline() {
        long t0 = System.nanoTime();
        assertThrows(IOException.class, () -> Retry.run(new Retry.Policy(50, 200, 200, 1), System.nanoTime() + 150_000_000L, () -> { throw new IOException(); }, e -> true));
        assertTrue((System.nanoTime() - t0) / 1e6 < 600);
    }
    @Test void backoffIsBoundedByTheCapAndJittered() {
        var p = new Retry.Policy(10, 10, 100, 2);
        boolean varied = false; long first = p.backoffMs(6);
        for (int i = 0; i < 200; i++) { long v = p.backoffMs(6); assertTrue(v >= 0 && v <= 100); if (v != first) varied = true; }
        assertTrue(varied);
    }
    @Test void rateLimiterAllowsBurstThenSheds() {
        AtomicLong ns = new AtomicLong(); var rl = new RateLimiter(10, 3, ns::get);
        assertTrue(rl.tryAcquire()); assertTrue(rl.tryAcquire()); assertTrue(rl.tryAcquire()); assertFalse(rl.tryAcquire());
    }
    @Test void rateLimiterRefillsOverTime() {
        AtomicLong ns = new AtomicLong(); var rl = new RateLimiter(10, 1, ns::get);
        assertTrue(rl.tryAcquire()); assertFalse(rl.tryAcquire());
        ns.addAndGet(100_000_000L); assertTrue(rl.tryAcquire()); assertFalse(rl.tryAcquire());
    }
}
