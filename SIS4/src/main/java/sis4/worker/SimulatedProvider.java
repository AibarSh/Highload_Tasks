package sis4.worker;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import sis4.db.Db;

/** Stand-in provider with controllable latency and failure rate (chaos endpoint changes them at runtime). */
public final class SimulatedProvider implements Provider {
    private volatile long latencyMs;
    private final long jitterMs;
    private volatile double failRate;
    private final double permanentShare;
    private final AtomicLong calls = new AtomicLong(), seq = new AtomicLong();

    public SimulatedProvider(long latencyMs, long jitterMs, double failRate, double permanentShare) {
        this.latencyMs = latencyMs; this.jitterMs = jitterMs; this.failRate = failRate; this.permanentShare = permanentShare;
    }

    public void configure(long latencyMs, double failRate) { this.latencyMs = latencyMs; this.failRate = failRate; }
    public long calls() { return calls.get(); }

    @Override
    public String send(Db.Delivery d) throws ProviderException, InterruptedException {
        calls.incrementAndGet();
        ThreadLocalRandom r = ThreadLocalRandom.current();
        long wait = latencyMs + (jitterMs > 0 ? r.nextLong(jitterMs + 1) : 0);
        if (wait > 0) Thread.sleep(wait);
        if (r.nextDouble() < failRate) {
            boolean permanent = r.nextDouble() < permanentShare;
            throw new ProviderException(permanent ? "provider rejected (permanent)" : "provider unavailable (transient)", permanent);
        }
        return "prov-" + seq.incrementAndGet();
    }
}
