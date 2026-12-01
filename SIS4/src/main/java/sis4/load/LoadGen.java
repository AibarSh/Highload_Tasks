package sis4.load;

import com.google.protobuf.Empty;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import notification.v1.Channel;
import notification.v1.GetNotificationRequest;
import notification.v1.GetNotificationResponse;
import notification.v1.NotificationServiceGrpc;
import notification.v1.SubmitEventRequest;
import notification.v1.SubmitEventResponse;

/**
 * OPEN-LOOP gRPC load generator. Requests are issued on a fixed schedule (rate:seconds stages) no matter how slow the
 * service is, and latency is measured from the INTENDED send time, so a stalled server cannot hide its own queueing
 * (no "coordinated omission"). A closed-loop tool would slow itself down together with the server and under-report p99.
 *
 * Output: JSON summary + per-second timeline CSV. Latency histogram: 2 % log buckets (percentile error <= 2 %).
 */
public final class LoadGen {
    private static final double LOG = Math.log(1.02);
    private static final int NB = (int) (Math.log(60_000_000.0) / LOG) + 2;     // up to 60 s in microseconds

    static final class Stats {
        final AtomicLongArray hist = new AtomicLongArray(NB), errHist = new AtomicLongArray(NB);
        final LongAdder sent = new LongAdder(), ok = new LongAdder(), err = new LongAdder(), late = new LongAdder();
        final ConcurrentHashMap<String, LongAdder> codes = new ConcurrentHashMap<>();
        final LongAdder sumUs = new LongAdder();
        final AtomicLong maxUs = new AtomicLong();
        void ok(long us) {
            ok.increment(); sumUs.add(us);
            hist.incrementAndGet(Math.min(NB - 1, (int) (Math.log(Math.max(1, us)) / LOG)));
            maxUs.accumulateAndGet(us, Math::max);
        }
        void err(String code, long us) {
            err.increment(); codes.computeIfAbsent(code, k -> new LongAdder()).increment();
            errHist.incrementAndGet(Math.min(NB - 1, (int) (Math.log(Math.max(1, us)) / LOG)));
        }
    }

    static double percentileMs(AtomicLongArray h, double q) {
        long total = 0;
        for (int i = 0; i < NB; i++) total += h.get(i);
        if (total == 0) return Double.NaN;
        long target = (long) Math.ceil(q * total), cum = 0;
        for (int i = 0; i < NB; i++) { cum += h.get(i); if (cum >= target) return Math.pow(1.02, i + 1) / 1000.0; }
        return Double.NaN;
    }

    public static void main(String[] a) throws Exception {
        Map<String, String> o = new HashMap<>();
        for (int i = 0; i + 1 < a.length; i += 2) o.put(a[i].replaceFirst("^--", ""), a[i + 1]);
        String[] targets = o.getOrDefault("target", "127.0.0.1:50051").split(",");
        String mode = o.getOrDefault("mode", "submit");
        String label = o.getOrDefault("label", "run");
        int warmup = Integer.parseInt(o.getOrDefault("warmup", "3"));
        int threads = Integer.parseInt(o.getOrDefault("threads", "2"));
        int nChannels = Integer.parseInt(o.getOrDefault("channels", "4"));
        int keys = Integer.parseInt(o.getOrDefault("keys", "200000"));
        double zipf = Double.parseDouble(o.getOrDefault("zipf", "1.0"));
        double getFraction = Double.parseDouble(o.getOrDefault("get-fraction", "0.8"));
        double missFraction = Double.parseDouble(o.getOrDefault("miss-fraction", "0.0"));
        long timeoutMs = Long.parseLong(o.getOrDefault("timeout-ms", "2000"));
        String lb = o.getOrDefault("lb", "pick_first");
        List<int[]> stages = new ArrayList<>();
        for (String s : o.getOrDefault("stages", "500:10").split(",")) { String[] p = s.split(":"); stages.add(new int[]{Integer.parseInt(p[0]), Integer.parseInt(p[1])}); }
        int totalSecs = stages.stream().mapToInt(s -> s[1]).sum();

        List<NotificationServiceGrpc.NotificationServiceStub> stubs = new ArrayList<>();
        List<ManagedChannel> chans = new ArrayList<>();
        for (int i = 0; i < nChannels; i++) {
            String t = targets[i % targets.length];
            NettyChannelBuilder b = NettyChannelBuilder.forTarget(lb.equals("round_robin") && targets.length == 1 ? "dns:///" + t : t).usePlaintext();
            if (lb.equals("round_robin")) b.defaultLoadBalancingPolicy("round_robin");
            ManagedChannel ch = b.build();
            chans.add(ch);
            stubs.add(NotificationServiceGrpc.newStub(ch));
        }

        // Zipf CDF over the seeded key space: a few keys are very hot, as in real status lookups
        double[] cdf = new double[keys];
        double acc = 0;
        for (int i = 0; i < keys; i++) { acc += zipf == 0 ? 1 : 1.0 / Math.pow(i + 1, zipf); cdf[i] = acc; }
        for (int i = 0; i < keys; i++) cdf[i] /= acc;

        final String runId = Long.toString(System.currentTimeMillis(), 36);
        final AtomicLong seq = new AtomicLong();
        final Stats[] perSec = new Stats[totalSecs + 1];
        for (int i = 0; i < perSec.length; i++) perSec[i] = new Stats();
        final Stats total = new Stats();
        final Stats[] holder = {total};

        // ---- warm-up: first stage's rate, results discarded
        if (warmup > 0) {
            Stats junk = new Stats();
            runStage(stubs, threads, stages.get(0)[0], warmup, mode, runId + "w", seq, cdf, getFraction, missFraction, timeoutMs, new Stats[]{junk}, null, 0, junk);
            Thread.sleep(500);
        }
        long t0 = System.nanoTime();
        final long startEpoch = System.currentTimeMillis();
        if (o.get("start-marker") != null) Files.writeString(Path.of(o.get("start-marker")), Long.toString(startEpoch));
        int base = 0;
        for (int[] st : stages) {
            runStage(stubs, threads, st[0], st[1], mode, runId, seq, cdf, getFraction, missFraction, timeoutMs, perSec, null, base, total);
            base += st[1];
        }
        Thread.sleep(Math.min(timeoutMs, 3000) + 200);       // let in-flight calls finish or time out
        double wall = (System.nanoTime() - t0) / 1e9;

        // ---- output
        String out = o.get("out"), tl = o.get("timeline");
        StringBuilder j = new StringBuilder();
        j.append("{\n  \"label\": \"").append(label).append("\",\n  \"mode\": \"").append(mode).append("\",\n  \"stages\": \"").append(o.getOrDefault("stages", "500:10")).append("\",\n");
        j.append("  \"start_epoch_ms\": ").append(startEpoch).append(",\n");
        j.append("  \"sent\": ").append(total.sent.sum()).append(",\n  \"ok\": ").append(total.ok.sum()).append(",\n  \"errors\": ").append(total.err.sum()).append(",\n");
        j.append("  \"late_sends_over_50ms\": ").append(total.late.sum()).append(",\n");
        j.append("  \"offered_rps\": ").append(String.format("%.1f", total.sent.sum() / (double) totalSecs)).append(",\n");
        j.append("  \"achieved_ok_rps\": ").append(String.format("%.1f", total.ok.sum() / (double) totalSecs)).append(",\n");
        j.append("  \"error_codes\": {");
        boolean first = true;
        for (var e : new TreeMap<>(total.codes).entrySet()) { j.append(first ? "" : ", ").append("\"").append(e.getKey()).append("\": ").append(e.getValue().sum()); first = false; }
        j.append("},\n");
        j.append(String.format("  \"error_latency_ms\": {\"p50\": %.3f, \"p95\": %.3f, \"p99\": %.3f},\n", percentileMs(total.errHist, .5), percentileMs(total.errHist, .95), percentileMs(total.errHist, .99)));
        long okc = Math.max(1, total.ok.sum());
        j.append(String.format("  \"latency_ms\": {\"mean\": %.3f, \"p50\": %.3f, \"p90\": %.3f, \"p95\": %.3f, \"p99\": %.3f, \"p999\": %.3f, \"max\": %.3f}\n}\n",
                total.sumUs.sum() / 1000.0 / okc, percentileMs(total.hist, .5), percentileMs(total.hist, .9), percentileMs(total.hist, .95),
                percentileMs(total.hist, .99), percentileMs(total.hist, .999), total.maxUs.get() / 1000.0));
        System.out.print(j);
        if (out != null) Files.writeString(Path.of(out), j.toString());
        if (tl != null) {
            try (PrintWriter w = new PrintWriter(tl)) {
                w.println("second,sent,ok,errors,p50_ms,p95_ms,p99_ms,err_p50_ms");
                for (int s = 0; s < totalSecs; s++) {
                    Stats x = perSec[s];
                    w.printf("%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f%n", s, x.sent.sum(), x.ok.sum(), x.err.sum(), percentileMs(x.hist, .5), percentileMs(x.hist, .95), percentileMs(x.hist, .99), percentileMs(x.errHist, .5));
                }
            }
        }
        for (ManagedChannel c : chans) c.shutdownNow();
        System.exit(0);
    }

    private static void runStage(List<NotificationServiceGrpc.NotificationServiceStub> stubs, int threads, int rate, int secs, String mode, String runId,
                                 AtomicLong seq, double[] cdf, double getFraction, double missFraction, long timeoutMs, Stats[] perSec, Object unused, int baseSecond, Stats total) throws Exception {
        Thread[] ts = new Thread[threads];
        final long start = System.nanoTime() + 100_000_000L;
        final double perThreadRate = (double) rate / threads;
        for (int t = 0; t < threads; t++) {
            final int tid = t;
            ts[t] = new Thread(() -> {
                java.util.concurrent.ThreadLocalRandom rnd = java.util.concurrent.ThreadLocalRandom.current();
                long n = (long) (perThreadRate * secs);
                for (long k = 0; k < n; k++) {
                    long intended = start + (long) (k * 1e9 / perThreadRate);
                    long now;
                    while ((now = System.nanoTime()) < intended) LockSupport.parkNanos(Math.min(intended - now, 200_000));
                    if (now - intended > 50_000_000L) total.late.increment();
                    int sec = (int) Math.min(secs - 1, (intended - start) / 1_000_000_000L) + baseSecond;
                    Stats ps = perSec.length == 1 ? perSec[0] : perSec[sec];
                    ps.sent.increment(); total.sent.increment();
                    var stub = stubs.get((int) ((seq.get() + tid) % stubs.size())).withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS);
                    boolean doGet = mode.equals("get") || (mode.equals("mixed") && rnd.nextDouble() < getFraction);
                    if (doGet) {
                        String id;
                        if (rnd.nextDouble() < missFraction) id = "missing-" + runId + "-" + seq.incrementAndGet();
                        else { int i = java.util.Arrays.binarySearch(cdf, rnd.nextDouble()); id = "seed-" + (i < 0 ? -i - 1 : i); }
                        stub.getNotification(GetNotificationRequest.newBuilder().setEventId(id).build(), new Obs<>(intended, ps, total, true));
                    } else {
                        long id = seq.incrementAndGet();
                        SubmitEventRequest req = SubmitEventRequest.newBuilder().setEventId("ld-" + runId + "-" + id).setRecipientId("user-" + rnd.nextInt(100000))
                                .setChannelValue(1 + (int) (id & 1)).setTemplateId("welcome").putData("name", "Load Test").putData("order", Long.toString(id)).putData("lang", "en").build();
                        stub.submitEvent(req, new Obs<>(intended, ps, total, false));
                    }
                }
            }, "gen-" + t);
            ts[t].start();
        }
        for (Thread t : ts) t.join();
    }

    private static final class Obs<T> implements StreamObserver<T> {
        final long intended; final Stats ps, total; final boolean isGet;
        boolean done;
        Obs(long intended, Stats ps, Stats total, boolean isGet) { this.intended = intended; this.ps = ps; this.total = total; this.isGet = isGet; }
        @Override public void onNext(T v) { }
        @Override public void onError(Throwable t) {
            String code = Status.fromThrowable(t).getCode().name();
            // NOT_FOUND on a deliberate miss is a correct answer, not a failure
            if (isGet && "NOT_FOUND".equals(code)) { long us = (System.nanoTime() - intended) / 1000; ps.ok(us); total.ok(us); return; }
            long eus = (System.nanoTime() - intended) / 1000;
            ps.err(code, eus); total.err(code, eus);
        }
        @Override public void onCompleted() { long us = (System.nanoTime() - intended) / 1000; ps.ok(us); total.ok(us); }
    }
}
