package sis4;

import static org.junit.jupiter.api.Assertions.*;

import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyChannelBuilder;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import notification.v1.*;

/** End-to-end tests of the whole service in one JVM. Needs Redis :6379 and PostgreSQL :5432/sis4 (scripts/local-infra.sh start) and PG_USER=bench. */
class PipelineTest {
    private App app;
    private ManagedChannel ch;
    private NotificationServiceGrpc.NotificationServiceBlockingStub stub;

    private void start(String... kv) throws Exception {
        Map<String, String> env = new HashMap<>();
        String[] base = {"GRPC_PORT", "0", "ADMIN_PORT", "0", "PG_USER", "bench", "CHAOS_ENABLED", "true", "TOPIC", "t-" + UUID.randomUUID(),
                "RETRY_POLL_MS", "100", "PROVIDER_LATENCY_MS", "5", "PROVIDER_JITTER_MS", "0", "PROVIDER_PERMANENT_SHARE", "0",
                "DB_CONNECT_TIMEOUT_MS", "300", "BUS_BLOCK_MS", "100"};
        for (int i = 0; i < base.length; i += 2) env.put(base[i], base[i + 1]);
        for (int i = 0; i < kv.length; i += 2) env.put(kv[i], kv[i + 1]);
        app = new App(new Config(env));
        ch = NettyChannelBuilder.forAddress("127.0.0.1", app.grpcPort()).usePlaintext().build();
        stub = NotificationServiceGrpc.newBlockingStub(ch);
    }

    @AfterEach void stop() { if (ch != null) ch.shutdownNow(); if (app != null) app.close(); }

    private static SubmitEventRequest req(String id, String name) {
        return SubmitEventRequest.newBuilder().setEventId(id).setRecipientId("u1").setChannel(Channel.CHANNEL_EMAIL).setTemplateId("welcome").putData("name", name).build();
    }
    private static String newId() { return "t-" + UUID.randomUUID(); }

    private void awaitStatus(String id, String status, long timeoutMs) throws Exception {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            var r = app.db().find(id);
            if (r != null && r.status().equals(status)) return;
            Thread.sleep(50);
        }
        fail("event " + id + " did not reach status " + status);
    }

    @Test void submittedEventIsDeliveredAndVisibleThroughTheApi() throws Exception {
        start(); String id = newId();
        var r = stub.submitEvent(req(id, "a"));
        assertEquals(DeliveryStatus.DELIVERY_STATUS_QUEUED, r.getStatus()); assertFalse(r.getDuplicate());
        awaitStatus(id, "sent", 5000);
        Thread.sleep(100);
        assertEquals(DeliveryStatus.DELIVERY_STATUS_SENT, stub.getNotification(GetNotificationRequest.newBuilder().setEventId(id).build()).getStatus());
    }

    @Test void duplicateSubmitIsAcceptedButDeliveredOnce() throws Exception {
        start(); String id = newId();
        assertFalse(stub.submitEvent(req(id, "a")).getDuplicate());
        assertTrue(stub.submitEvent(req(id, "a")).getDuplicate());
        awaitStatus(id, "sent", 5000); Thread.sleep(500);
        assertEquals(1, app.provider().calls());
    }

    @Test void sameIdWithDifferentPayloadIsRejected() throws Exception {
        start(); String id = newId();
        stub.submitEvent(req(id, "a"));
        var e = assertThrows(StatusRuntimeException.class, () -> stub.submitEvent(req(id, "DIFFERENT")));
        assertEquals(Status.Code.ALREADY_EXISTS, e.getStatus().getCode());
    }

    @Test void invalidRequestIsRejected() throws Exception {
        start();
        var e = assertThrows(StatusRuntimeException.class, () -> stub.submitEvent(SubmitEventRequest.newBuilder().setEventId("x").build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
    }

    @Test void unknownEventIsNotFound() throws Exception {
        start();
        var e = assertThrows(StatusRuntimeException.class, () -> stub.getNotification(GetNotificationRequest.newBuilder().setEventId(newId()).build()));
        assertEquals(Status.Code.NOT_FOUND, e.getStatus().getCode());
    }

    @Test void acceptedButNotYetProcessedEventReportsQueued() throws Exception {
        start("MODE", "api");                      // no worker: the event stays in the queue
        String id = newId();
        stub.submitEvent(req(id, "a"));
        assertEquals(DeliveryStatus.DELIVERY_STATUS_QUEUED, stub.getNotification(GetNotificationRequest.newBuilder().setEventId(id).build()).getStatus());
    }

    @Test void freshCacheEntriesAreServedWithoutTouchingTheDatabase() throws Exception {
        start("CACHE_FRESH_MS", "60000"); String id = newId();
        stub.submitEvent(req(id, "a")); awaitStatus(id, "sent", 5000); Thread.sleep(200);
        long misses = app.metrics().count("sis4_cache_misses_total");
        for (int i = 0; i < 20; i++) stub.getNotification(GetNotificationRequest.newBuilder().setEventId(id).build());
        assertEquals(misses, app.metrics().count("sis4_cache_misses_total"));
        assertTrue(app.metrics().count("sis4_cache_hits_total") >= 20);
    }

    private void seedStaleEntry(String id) throws Exception {
        app.redis().setPx("st:" + id, "sent|1|" + System.currentTimeMillis() + "|" + (System.currentTimeMillis() - 60_000), 60_000);
    }

    @Test void staleEntryIsServedAndFlaggedWhenTheDatabaseIsDown() throws Exception {
        start("PG_PORT", "1", "CACHE_FRESH_MS", "50"); String id = newId();
        seedStaleEntry(id);
        var r = stub.getNotification(GetNotificationRequest.newBuilder().setEventId(id).build());
        assertEquals(DeliveryStatus.DELIVERY_STATUS_SENT, r.getStatus()); assertTrue(r.getStale());
    }

    @Test void withoutStaleServingTheSameOutageIsAnError() throws Exception {
        start("PG_PORT", "1", "CACHE_FRESH_MS", "50", "SERVE_STALE", "false"); String id = newId();
        seedStaleEntry(id);
        var e = assertThrows(StatusRuntimeException.class, () -> stub.getNotification(GetNotificationRequest.newBuilder().setEventId(id).build()));
        assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
    }

    @Test void deliveriesParkedDuringProviderOutageCompleteAfterRecovery() throws Exception {
        start("BREAKER_OPEN_MS", "500", "BREAKER_MIN_CALLS", "5", "MAX_DELIVERY_ATTEMPTS", "50");
        app.provider().configure(5, 1.0);                               // provider is down
        String[] ids = new String[30];
        for (int i = 0; i < ids.length; i++) { ids[i] = newId(); stub.submitEvent(req(ids[i], "a")); }
        Thread.sleep(1500);
        assertTrue(app.metrics().count("sis4_worker_parked_total") > 0, "breaker should park deliveries instead of calling a dead provider");
        app.provider().configure(5, 0.0);                               // recovery
        for (String id : ids) awaitStatus(id, "sent", 40_000);
    }

    @Test void whenTheQueueIsDownSubmitFailsFastAndTheServiceStillStarts() throws Exception {
        start("REDIS_PORT", "1");
        long t0 = System.nanoTime();
        var e = assertThrows(StatusRuntimeException.class, () -> stub.submitEvent(req(newId(), "a")));
        assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
        assertTrue((System.nanoTime() - t0) / 1e6 < 2000);
    }

    @Test void overloadIsShedWithResourceExhausted() throws Exception {
        start("RATE_LIMIT_RPS", "5");
        int shed = 0;
        for (int i = 0; i < 30; i++) {
            try { stub.submitEvent(req(newId(), "a")); }
            catch (StatusRuntimeException e) { if (e.getStatus().getCode() == Status.Code.RESOURCE_EXHAUSTED) shed++; }
        }
        assertTrue(shed > 0);
    }
}
