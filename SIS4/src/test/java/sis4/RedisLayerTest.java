package sis4;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import sis4.bus.EventBus;
import sis4.bus.RedisStreamEventBus;
import sis4.cache.RespClient;
import sis4.cache.SingleFlight;
import sis4.cache.StatusCache;
import sis4.obs.Metrics;
import sis4.resilience.CircuitBreaker;

/** Needs a Redis on 127.0.0.1:6379 (scripts/local-infra.sh start). */
class RedisLayerTest {
    static RespClient redis;
    static String id() { return UUID.randomUUID().toString(); }
    static StatusCache cache(long freshMs) { return new StatusCache(redis, new CircuitBreaker("r", 20, 10, 0.5, 1000, 2), new Metrics(), freshMs, freshMs, 60); }

    @BeforeAll static void up() { redis = new RespClient("127.0.0.1", 6379, 8, 200, 500, 100); assertTrue(redis.ping(), "start Redis first"); }
    @AfterAll static void down() { redis.close(); }

    @Test void setAndGetRoundTrip() throws Exception { String k = id(); redis.setPx(k, "v", 5000); assertEquals("v", redis.get(k)); }
    @Test void missingKeyIsNull() throws Exception { assertNull(redis.get(id())); }
    @Test void setNxOnlyFirstWriterWins() throws Exception { String k = id(); assertTrue(redis.setNxEx(k, "a", 10)); assertFalse(redis.setNxEx(k, "b", 10)); assertEquals("a", redis.get(k)); }
    @Test void pipelineReturnsRepliesInOrder() throws Exception {
        String k = id();
        var r = redis.pipeline(List.of(new Object[]{"SET", k, "1"}, new Object[]{"INCR", k}, new Object[]{"GET", k}));
        assertEquals(3, r.size()); assertEquals(2L, r.get(1)); assertEquals("2", RespClient.str(r.get(2)));
    }
    @Test void errorReplyDoesNotBreakTheConnection() throws Exception {
        assertThrows(RespClient.RedisException.class, () -> redis.call("NOSUCHCOMMAND"));
        assertTrue(redis.ping());
    }
    @Test void unreachableRedisFailsFast() {
        try (RespClient dead = new RespClient("127.0.0.1", 1, 2, 200, 200, 50)) {
            long t0 = System.nanoTime();
            assertThrows(IOException.class, () -> dead.get("x"));
            assertTrue((System.nanoTime() - t0) / 1e6 < 1000);
        }
    }
    @Test void cacheStoresAndReturnsEntries() { var c = cache(10_000); String k = id(); c.put(k, "sent", 2, 123L); var e = c.peek(k); assertEquals("sent", e.status()); assertEquals(2, e.attempts()); assertTrue(c.isFresh(e, System.currentTimeMillis())); }
    @Test void entryBecomesStaleButStaysReadable() throws Exception { var c = cache(50); String k = id(); c.put(k, "sent", 1, 1L); Thread.sleep(150); var e = c.peek(k); assertNotNull(e); assertFalse(c.isFresh(e, System.currentTimeMillis())); }
    @Test void negativeEntriesAreMarked() { var c = cache(10_000); String k = id(); c.putNegative(k); assertTrue(c.peek(k).negative()); }
    @Test void cacheFailureIsAMissNotAnException() {
        try (RespClient dead = new RespClient("127.0.0.1", 1, 2, 100, 100, 50)) {
            var c = new StatusCache(dead, new CircuitBreaker("r", 20, 10, 0.5, 1000, 2), new Metrics(), 1000, 1000, 60);
            assertNull(c.peek("x")); c.put("x", "sent", 1, 1L);
        }
    }
    @Test void singleFlightRunsTheLoaderOnceForConcurrentCallers() throws Exception {
        SingleFlight<String> sf = new SingleFlight<>(); AtomicInteger loads = new AtomicInteger();
        int n = 20; CountDownLatch go = new CountDownLatch(1), done = new CountDownLatch(n);
        for (int i = 0; i < n; i++) new Thread(() -> { try { go.await(); sf.get("k", () -> { loads.incrementAndGet(); Thread.sleep(200); return "v"; }); } catch (Exception ignored) { } done.countDown(); }).start();
        go.countDown(); done.await();
        assertEquals(1, loads.get()); assertEquals(n - 1, sf.coalescedCalls());
    }
    @Test void busDeliversPublishedMessagesAndAcknowledgesThem() throws Exception {
        String topic = "t-" + id(), group = "g";
        try (var bus = new RedisStreamEventBus(redis, 1000, 100, 1000)) {
            List<String> got = Collections.synchronizedList(new ArrayList<>());
            bus.subscribe(topic, group, "c1", 10, b -> b.forEach(m -> got.add(m.key())));
            for (int i = 0; i < 5; i++) bus.publish(topic, "k" + i, new byte[]{1});
            for (int i = 0; i < 50 && got.size() < 5; i++) Thread.sleep(100);
            assertEquals(5, got.size());
            Thread.sleep(300);
            assertEquals(0, bus.backlog(topic, group));
        }
    }
    @Test void failedHandlerCausesRedelivery() throws Exception {
        String topic = "t-" + id();
        try (var bus = new RedisStreamEventBus(redis, 1000, 100, 1000)) {
            AtomicInteger attempts = new AtomicInteger();
            bus.subscribe(topic, "g", "c1", 10, b -> { if (attempts.incrementAndGet() < 3) throw new IllegalStateException("boom"); });
            bus.publish(topic, "k", new byte[]{1});
            for (int i = 0; i < 50 && attempts.get() < 3; i++) Thread.sleep(100);
            assertTrue(attempts.get() >= 3);
        }
    }
}
