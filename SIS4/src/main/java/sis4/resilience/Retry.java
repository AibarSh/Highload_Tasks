package sis4.resilience;

import java.util.concurrent.Callable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Predicate;

/** Retry with exponential backoff and FULL jitter (random wait in [0, cap]) so clients do not retry in lock-step. */
public final class Retry {
    private Retry() {}

    public record Policy(int maxAttempts, long initialBackoffMs, long maxBackoffMs, double multiplier) {
        /** cap doubles each attempt up to maxBackoff; the actual wait is uniform in [0, cap]. */
        public long backoffMs(int attempt) {
            double cap = Math.min(maxBackoffMs, initialBackoffMs * Math.pow(multiplier, Math.max(0, attempt - 1)));
            return ThreadLocalRandom.current().nextLong((long) cap + 1);
        }
    }

    /** Runs c up to maxAttempts times; only exceptions accepted by `retryable` are retried; never sleeps past the deadline. */
    public static <T> T run(Policy p, long deadlineNanos, Callable<T> c, Predicate<Exception> retryable) throws Exception {
        Exception last = null;
        for (int attempt = 1; attempt <= p.maxAttempts(); attempt++) {
            if (System.nanoTime() >= deadlineNanos) break;
            try {
                return c.call();
            } catch (Exception e) {
                last = e;
                if (!retryable.test(e) || attempt == p.maxAttempts()) throw e;
            }
            long sleepMs = Math.min(p.backoffMs(attempt), Math.max(0, (deadlineNanos - System.nanoTime()) / 1_000_000));
            if (sleepMs > 0) Thread.sleep(sleepMs);
        }
        if (last != null) throw last;
        throw new java.util.concurrent.TimeoutException("deadline exhausted before first attempt");
    }
}
