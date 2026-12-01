package sis4.api;

import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.Semaphore;
import notification.v1.DeliveryStatus;
import notification.v1.GetNotificationRequest;
import notification.v1.GetNotificationResponse;
import notification.v1.NotificationServiceGrpc;
import notification.v1.SubmitEventRequest;
import notification.v1.SubmitEventResponse;
import sis4.Config;
import sis4.bus.EventBus;
import sis4.cache.RespClient;
import sis4.cache.SingleFlight;
import sis4.cache.StatusCache;
import sis4.db.Db;
import sis4.obs.Metrics;
import sis4.resilience.Bulkhead;
import sis4.resilience.BulkheadFullException;
import sis4.resilience.CircuitBreaker;
import sis4.resilience.CircuitOpenException;
import sis4.resilience.RateLimiter;

/**
 * gRPC front door.
 *
 * Submit  : shed load -> validate -> idempotency gate (Redis, fail-open) -> publish to the queue (bulkhead + breaker) -> ack QUEUED.
 *           The ack means "durably accepted by the queue", never "delivered".
 * Get     : fresh cache hit -> single-flight DB load (bulkhead + breaker) -> on DB failure serve the STALE cached entry (flagged).
 */
public final class NotificationApi extends NotificationServiceGrpc.NotificationServiceImplBase {
    private final Config cfg;
    private final Metrics metrics;
    private final Db db;
    private final EventBus bus;
    private final StatusCache cache;
    private final RespClient redis;
    private final CircuitBreaker redisBreaker, dbBreaker, busBreaker;
    private final Bulkhead busBulkhead, dbBulkhead;
    private final RateLimiter limiter;                         // null = unlimited
    private final Semaphore inflight;
    private final SingleFlight<Db.StatusRow> flight = new SingleFlight<>();
    private final String topic;
    private final boolean cacheOn, idemOn, serveStale, syncMode;
    private final long idemTtlSeconds;

    public NotificationApi(Config cfg, Metrics metrics, Db db, EventBus bus, StatusCache cache, RespClient redis,
                           CircuitBreaker redisBreaker, CircuitBreaker dbBreaker, CircuitBreaker busBreaker,
                           Bulkhead busBulkhead, Bulkhead dbBulkhead, RateLimiter limiter) {
        this.cfg = cfg; this.metrics = metrics; this.db = db; this.bus = bus; this.cache = cache; this.redis = redis;
        this.redisBreaker = redisBreaker; this.dbBreaker = dbBreaker; this.busBreaker = busBreaker;
        this.busBulkhead = busBulkhead; this.dbBulkhead = dbBulkhead; this.limiter = limiter;
        this.inflight = new Semaphore(cfg.integer("MAX_INFLIGHT", 256));
        this.topic = cfg.str("TOPIC", "notification-events");
        this.cacheOn = cfg.bool("CACHE_ENABLED", true);
        this.idemOn = cfg.bool("IDEMPOTENCY_ENABLED", true);
        this.serveStale = cfg.bool("SERVE_STALE", true);
        this.syncMode = cfg.str("SUBMIT_MODE", "async").equals("sync");
        this.idemTtlSeconds = cfg.lng("IDEMPOTENCY_TTL_S", 86_400);
        metrics.gauge("sis4_inflight", () -> (double) (cfg.integer("MAX_INFLIGHT", 256) - inflight.availablePermits()));
        metrics.gauge("sis4_singleflight_coalesced_total", () -> (double) flight.coalescedCalls());
    }

    private boolean shed(StreamObserver<?> out) {
        if (!inflight.tryAcquire()) {
            metrics.inc("sis4_shed_total{reason=\"inflight\"}");
            out.onError(Status.RESOURCE_EXHAUSTED.withDescription("too many requests in flight").asRuntimeException());
            return true;
        }
        if (limiter != null && !limiter.tryAcquire()) {
            inflight.release();
            metrics.inc("sis4_shed_total{reason=\"rate\"}");
            out.onError(Status.RESOURCE_EXHAUSTED.withDescription("rate limit").asRuntimeException());
            return true;
        }
        return false;
    }

    // ------------------------------------------------------------------ SubmitEvent
    @Override
    public void submitEvent(SubmitEventRequest req, StreamObserver<SubmitEventResponse> out) {
        if (shed(out)) return;
        try {
            if (req.getEventId().isEmpty() || req.getEventId().length() > 128 || req.getRecipientId().isEmpty()
                    || req.getTemplateId().isEmpty() || req.getChannelValue() == 0 || req.getChannelValue() > 2) {
                out.onError(Status.INVALID_ARGUMENT.withDescription("event_id, recipient_id, template_id and a known channel are required").asRuntimeException());
                return;
            }
            final String id = req.getEventId();
            final String fp = Fingerprint.of(req);
            final String idemKey = "idem:" + id;

            if (idemOn) {
                String existing = null;
                try { existing = redisBreaker.call(() -> redis.get(idemKey)); }
                catch (Exception e) { metrics.inc("sis4_idempotency_gate_unavailable_total"); }       // fail-open: the DB insert is the real guard
                if (existing != null) {
                    if (!existing.equals(fp)) {
                        out.onError(Status.ALREADY_EXISTS.withDescription("event_id reused with a different payload").asRuntimeException());
                        return;
                    }
                    metrics.inc("sis4_submit_duplicate_total");
                    out.onNext(SubmitEventResponse.newBuilder().setEventId(id).setStatus(DeliveryStatus.DELIVERY_STATUS_QUEUED).setDuplicate(true).build());
                    out.onCompleted();
                    return;
                }
            }

            byte[] bytes = req.toByteArray();
            boolean duplicate = false;
            try {
                if (syncMode) {
                    Db.Delivery d = new Db.Delivery(id, req.getRecipientId(), req.getChannelValue(), req.getTemplateId(), bytes, 0);
                    duplicate = !dbBulkhead.call(() -> dbBreaker.call(() -> db.insertSync(d)));
                } else {
                    busBulkhead.call(() -> busBreaker.call(() -> { bus.publish(topic, id, bytes); return null; }));
                }
            } catch (CircuitOpenException | BulkheadFullException e) {
                metrics.inc("sis4_submit_rejected_total{reason=\"dependency\"}");
                out.onError(Status.UNAVAILABLE.withDescription("queue unavailable: " + e.getMessage()).asRuntimeException());
                return;
            } catch (Exception e) {
                metrics.inc("sis4_submit_rejected_total{reason=\"error\"}");
                out.onError(Status.UNAVAILABLE.withDescription("queue unavailable").asRuntimeException());
                return;
            }

            if (idemOn) {
                try { redisBreaker.call(() -> redis.setNxEx(idemKey, fp, idemTtlSeconds)); }
                catch (Exception e) { metrics.inc("sis4_idempotency_gate_unavailable_total"); }
            }
            metrics.inc("sis4_submit_accepted_total");
            out.onNext(SubmitEventResponse.newBuilder().setEventId(id).setStatus(DeliveryStatus.DELIVERY_STATUS_QUEUED).setDuplicate(duplicate).build());
            out.onCompleted();
        } finally {
            inflight.release();
        }
    }

    // ------------------------------------------------------------------ GetNotification
    @Override
    public void getNotification(GetNotificationRequest req, StreamObserver<GetNotificationResponse> out) {
        if (shed(out)) return;
        try {
            final String id = req.getEventId();
            if (id.isEmpty()) {
                out.onError(Status.INVALID_ARGUMENT.withDescription("event_id required").asRuntimeException());
                return;
            }
            StatusCache.Entry stale = null;
            if (cacheOn) {
                StatusCache.Entry e = cache.peek(id);
                if (e != null && cache.isFresh(e, System.currentTimeMillis())) {
                    metrics.inc("sis4_cache_hits_total");
                    if (e.negative()) notFound(out); else out.onNext(respond(id, e.status(), e.attempts(), e.updatedAtMs(), false));
                    if (!e.negative()) out.onCompleted();
                    return;
                }
                stale = e;
                metrics.inc("sis4_cache_misses_total");
            }

            Db.StatusRow row;
            try {
                row = flight.get(id, () -> dbBulkhead.call(() -> dbBreaker.call(() -> db.find(id))));
            } catch (Exception e) {
                if (serveStale && stale != null && !stale.negative()) {
                    metrics.inc("sis4_stale_served_total");
                    out.onNext(respond(id, stale.status(), stale.attempts(), stale.updatedAtMs(), true));
                    out.onCompleted();
                } else {
                    metrics.inc("sis4_get_unavailable_total");
                    out.onError(Status.UNAVAILABLE.withDescription("status store unavailable").asRuntimeException());
                }
                return;
            }

            if (row != null) {
                if (cacheOn) cache.put(id, row.status(), row.attempts(), row.updatedAtMs());
                out.onNext(respond(id, row.status(), row.attempts(), row.updatedAtMs(), false));
                out.onCompleted();
                return;
            }
            // Not in the DB: it may simply not have been processed yet (accepted but still in the queue).
            String accepted = null;
            if (idemOn) { try { accepted = redisBreaker.call(() -> redis.get("idem:" + id)); } catch (Exception ignored) { } }
            if (accepted != null) {
                out.onNext(GetNotificationResponse.newBuilder().setEventId(id).setStatus(DeliveryStatus.DELIVERY_STATUS_QUEUED).build());
                out.onCompleted();
                return;
            }
            if (cacheOn) cache.putNegative(id);
            notFound(out);
        } finally {
            inflight.release();
        }
    }

    private static void notFound(StreamObserver<GetNotificationResponse> out) {
        out.onError(Status.NOT_FOUND.withDescription("unknown event_id").asRuntimeException());
    }

    private static GetNotificationResponse respond(String id, String status, int attempts, long updatedAtMs, boolean stale) {
        DeliveryStatus s = switch (status) {
            case "sent" -> DeliveryStatus.DELIVERY_STATUS_SENT;
            case "failed" -> DeliveryStatus.DELIVERY_STATUS_FAILED;
            case "retry" -> DeliveryStatus.DELIVERY_STATUS_RETRYING;
            default -> DeliveryStatus.DELIVERY_STATUS_QUEUED;
        };
        return GetNotificationResponse.newBuilder().setEventId(id).setStatus(s).setAttempts(attempts)
                .setUpdatedAt(Timestamp.newBuilder().setSeconds(updatedAtMs / 1000).setNanos((int) (updatedAtMs % 1000) * 1_000_000))
                .setStale(stale).build();
    }
}
