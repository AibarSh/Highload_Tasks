package sis4.bus;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import sis4.Config;

/**
 * Production EventBus on Apache Kafka (needs org.apache.kafka:kafka-clients; see pom.xml).
 *
 * *** NOT EXECUTED: no Kafka broker (and no kafka-clients jar) was obtainable in the environment where SIS #4 was built, so this
 * *** file has never been compiled or run. It lives in src/kafka/java (outside the default build) and is enabled by the Maven
 * *** profile "kafka". Run the EventBus contract tests against a real broker before relying on it.
 *
 * Producer: acks=all + idempotent producer + short timeouts => publish() either returns after the leader and all in-sync
 * replicas have the record, or fails within ~2 s (so the circuit breaker and the client's retry take over).
 * Consumer: manual commit AFTER the handler succeeds => at-least-once. key = event_id => all copies of one event go to the
 * same partition, so one consumer handles them in order (this is what the Redis stand-in cannot give).
 */
public final class KafkaEventBus implements EventBus {
    private final Config cfg;
    private final KafkaProducer<String, byte[]> producer;
    private final long sendTimeoutMs;
    private final List<Sub> subs = new CopyOnWriteArrayList<>();

    public KafkaEventBus(Config cfg) {
        this.cfg = cfg;
        this.sendTimeoutMs = cfg.lng("KAFKA_SEND_TIMEOUT_MS", 2000);
        Properties p = new Properties();
        p.put("bootstrap.servers", cfg.str("KAFKA_BOOTSTRAP", "kafka:9092"));
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        p.put("acks", "all");
        p.put("enable.idempotence", "true");                       // retries inside the producer cannot create duplicates
        p.put("linger.ms", cfg.str("KAFKA_LINGER_MS", "5"));       // small batching window: much higher throughput for ~5 ms of latency
        p.put("batch.size", cfg.str("KAFKA_BATCH_BYTES", "65536"));
        p.put("compression.type", cfg.str("KAFKA_COMPRESSION", "lz4"));
        p.put("max.block.ms", "1000");                             // metadata fetch / full buffer must not block a request thread
        p.put("request.timeout.ms", "1500");
        p.put("delivery.timeout.ms", cfg.str("KAFKA_DELIVERY_TIMEOUT_MS", "2500"));
        this.producer = new KafkaProducer<>(p);
    }

    @Override
    public void publish(String topic, String key, byte[] value) throws BusException {
        try {
            producer.send(new ProducerRecord<>(topic, key, value)).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BusException("interrupted while publishing to " + topic, e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw new BusException("publish to " + topic + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public Subscription subscribe(String topic, String group, String consumerName, int batchSize, BatchHandler handler) {
        Sub s = new Sub(topic, group, consumerName, batchSize, handler);
        subs.add(s);
        s.thread.start();
        return s;
    }

    private final class Sub implements Subscription {
        final String topic, group;
        final Thread thread;
        final AtomicLong lag = new AtomicLong(-1);
        volatile boolean stop;

        Sub(String topic, String group, String consumerName, int batchSize, BatchHandler handler) {
            this.topic = topic; this.group = group;
            this.thread = new Thread(() -> run(consumerName, batchSize, handler), "kafka-consumer-" + topic);
            this.thread.setDaemon(true);
        }

        private Properties props(String consumerName, int batchSize) {
            Properties p = new Properties();
            p.put("bootstrap.servers", cfg.str("KAFKA_BOOTSTRAP", "kafka:9092"));
            p.put("group.id", group);
            p.put("client.id", consumerName);
            p.put("key.deserializer", StringDeserializer.class.getName());
            p.put("value.deserializer", ByteArrayDeserializer.class.getName());
            p.put("enable.auto.commit", "false");                  // we commit only after the handler succeeded
            p.put("auto.offset.reset", "earliest");
            p.put("max.poll.records", Integer.toString(batchSize));
            p.put("max.poll.interval.ms", cfg.str("KAFKA_MAX_POLL_INTERVAL_MS", "120000"));   // must exceed the slowest batch
            p.put("session.timeout.ms", "15000");
            // cooperative rebalancing: when the autoscaler adds/removes a worker only the moved partitions pause, not all of them
            p.put("partition.assignment.strategy", "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
            return p;
        }

        private void run(String consumerName, int batchSize, BatchHandler handler) {
            long backoff = 50;
            while (!stop) {
                try (KafkaConsumer<String, byte[]> c = new KafkaConsumer<>(props(consumerName, batchSize))) {
                    c.subscribe(List.of(topic));
                    while (!stop) {
                        ConsumerRecords<String, byte[]> recs = c.poll(Duration.ofMillis(200));
                        updateLag(c);
                        if (recs.isEmpty()) continue;
                        List<Message> batch = new ArrayList<>(recs.count());
                        for (ConsumerRecord<String, byte[]> r : recs) batch.add(new Message(r.key(), r.value()));
                        try {
                            handler.handle(batch);
                            c.commitSync();                         // success: offsets move forward
                            backoff = 50;
                        } catch (Exception e) {
                            // failure: rewind every partition to the first uncommitted record => the same batch is delivered again
                            for (TopicPartition tp : recs.partitions()) c.seek(tp, recs.records(tp).get(0).offset());
                            Thread.sleep(backoff);
                            backoff = Math.min(backoff * 2, 2000);
                        }
                    }
                } catch (InterruptedException e) {
                    return;
                } catch (RuntimeException e) {                      // broker unreachable, rebalance error ...: rebuild the consumer and go on
                    try { Thread.sleep(backoff); } catch (InterruptedException ie) { return; }
                    backoff = Math.min(backoff * 2, 5000);
                }
            }
        }

        /** per-pod lag = sum over the partitions assigned to this consumer of (end offset - position) */
        private void updateLag(KafkaConsumer<String, byte[]> c) {
            try {
                var assigned = c.assignment();
                if (assigned.isEmpty()) return;
                var ends = c.endOffsets(assigned);
                long sum = 0;
                for (TopicPartition tp : assigned) sum += Math.max(0, ends.get(tp) - c.position(tp));
                lag.set(sum);
            } catch (RuntimeException ignored) { }
        }

        @Override public void close() { stop = true; thread.interrupt(); }
    }

    @Override
    public long backlog(String topic, String group) {
        long total = -1;
        for (Sub s : subs) if (s.topic.equals(topic) && s.group.equals(group) && s.lag.get() >= 0) total = Math.max(0, total) + s.lag.get();
        return total;
    }

    @Override
    public void close() {
        for (Sub s : subs) s.close();
        producer.close(Duration.ofSeconds(2));
    }
}
