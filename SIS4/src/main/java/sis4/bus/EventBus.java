package sis4.bus;

import java.util.List;

/**
 * The asynchronous backbone. Two implementations share these semantics:
 *   KafkaEventBus       - production (Kafka topic, consumer group, offsets)  -- NOT executed in the build sandbox
 *   RedisStreamEventBus - local/CI stand-in (Redis Stream, consumer group, pending-entries list)
 *
 * Delivery contract (AT LEAST ONCE):
 *   publish() returns only after the broker has durably accepted the message, or throws BusException.
 *   The handler of a subscription gets batches. If it returns normally, the batch is acknowledged (offset committed / XACK).
 *   If it throws, the batch is NOT acknowledged and is delivered again (after a short backoff). Crashing mid-batch has the
 *   same effect. Therefore consumers must be idempotent. "Poison" messages are the handler's job (route them to the DLQ topic
 *   and return normally) so that an infrastructure outage can never push healthy messages into the DLQ.
 */
public interface EventBus extends AutoCloseable {
    record Message(String key, byte[] value) {}

    @FunctionalInterface
    interface BatchHandler { void handle(List<Message> batch) throws Exception; }

    interface Subscription extends AutoCloseable { @Override void close(); }

    final class BusException extends Exception {
        public BusException(String m, Throwable cause) { super(m, cause); }
    }

    void publish(String topic, String key, byte[] value) throws BusException;

    Subscription subscribe(String topic, String group, String consumerName, int batchSize, BatchHandler handler);

    /** Messages produced but not yet fully processed for this group (undelivered + delivered-not-acked), -1 if unknown. */
    long backlog(String topic, String group);

    @Override void close();
}
