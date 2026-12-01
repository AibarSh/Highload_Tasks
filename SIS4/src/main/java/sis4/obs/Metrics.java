package sis4.obs;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/** Tiny Prometheus-text metrics registry (counters, gauges, latency histograms). No dependencies. */
public final class Metrics {
    public static final double[] BUCKETS_MS = {0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000};

    public static final class Histogram {
        private final LongAdder[] buckets = new LongAdder[BUCKETS_MS.length + 1];
        private final LongAdder count = new LongAdder();
        private final DoubleAdder sum = new DoubleAdder();
        Histogram() { for (int i = 0; i < buckets.length; i++) buckets[i] = new LongAdder(); }
        public void observeMs(double ms) {
            int i = 0;
            while (i < BUCKETS_MS.length && ms > BUCKETS_MS[i]) i++;
            buckets[i].increment();
            count.increment();
            sum.add(ms);
        }
        public long count() { return count.sum(); }
    }

    private final ConcurrentHashMap<String, LongAdder> counters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Histogram> histograms = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Supplier<Double>> gauges = new ConcurrentHashMap<>();

    public void inc(String name) { inc(name, 1); }
    public void inc(String name, long n) { counters.computeIfAbsent(name, k -> new LongAdder()).add(n); }
    public long count(String name) { LongAdder a = counters.get(name); return a == null ? 0 : a.sum(); }
    public Histogram histogram(String name) { return histograms.computeIfAbsent(name, k -> new Histogram()); }
    public void gauge(String name, Supplier<Double> s) { gauges.put(name, s); }

    /** name may carry labels: foo{a="b"}; histogram bucket lines add the le label. */
    private static String withLabel(String name, String suffix, String extra) {
        int b = name.indexOf('{');
        String base = b < 0 ? name : name.substring(0, b);
        String labels = b < 0 ? "" : name.substring(b + 1, name.length() - 1);
        String all = labels.isEmpty() ? extra : (extra.isEmpty() ? labels : labels + "," + extra);
        return base + suffix + (all.isEmpty() ? "" : "{" + all + "}");
    }

    public String render() {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, LongAdder> e : new TreeMap<>(counters).entrySet())
            sb.append(e.getKey()).append(' ').append(e.getValue().sum()).append('\n');
        for (Map.Entry<String, Supplier<Double>> e : new TreeMap<>(gauges).entrySet()) {
            double v;
            try { v = e.getValue().get(); } catch (RuntimeException ex) { continue; }
            sb.append(e.getKey()).append(' ').append(v).append('\n');
        }
        for (Map.Entry<String, Histogram> e : new TreeMap<>(histograms).entrySet()) {
            long cum = 0;
            Histogram h = e.getValue();
            for (int i = 0; i < BUCKETS_MS.length; i++) {
                cum += h.buckets[i].sum();
                sb.append(withLabel(e.getKey(), "_bucket", "le=\"" + BUCKETS_MS[i] + "\"")).append(' ').append(cum).append('\n');
            }
            cum += h.buckets[BUCKETS_MS.length].sum();
            sb.append(withLabel(e.getKey(), "_bucket", "le=\"+Inf\"")).append(' ').append(cum).append('\n');
            sb.append(withLabel(e.getKey(), "_sum", "")).append(' ').append(h.sum.sum()).append('\n');
            sb.append(withLabel(e.getKey(), "_count", "")).append(' ').append(h.count.sum()).append('\n');
        }
        return sb.toString();
    }
}
