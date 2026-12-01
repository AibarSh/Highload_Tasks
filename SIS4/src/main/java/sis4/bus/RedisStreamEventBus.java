package sis4.bus;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import sis4.cache.RespClient;

/**
 * EventBus on Redis Streams (consumer groups). Used where no Kafka broker is available (unit tests, laptops, this sandbox).
 *
 * Mapping to Kafka concepts: stream = topic, consumer group = consumer group, XACK = offset commit,
 * pending-entries list (PEL) = uncommitted messages, XAUTOCLAIM = another consumer taking over a dead consumer's partitions.
 * Difference: no partitions/key ordering, and Redis is a single node, so this stand-in is NOT as durable as a replicated Kafka log.
 */
public final class RedisStreamEventBus implements EventBus {
    private final RespClient redis;
    private final long claimIdleMs, maxLen;
    private final int blockMs;
    private final List<Sub> subs = new CopyOnWriteArrayList<>();

    public RedisStreamEventBus(RespClient redis, long claimIdleMs, int blockMs, long maxLen) {
        this.redis = redis; this.claimIdleMs = claimIdleMs; this.blockMs = blockMs; this.maxLen = maxLen;
    }

    @Override
    public void publish(String topic, String key, byte[] value) throws BusException {
        try {
            redis.call("XADD", topic, "MAXLEN", "~", maxLen, "*", "k", key, "v", value);
        } catch (IOException e) {
            throw new BusException("publish to " + topic + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public Subscription subscribe(String topic, String group, String consumer, int batchSize, BatchHandler handler) {
        // The consumer group is created INSIDE the consumer loop, with retry: a worker that starts while the queue is briefly
        // unreachable must keep trying instead of crash-looping (and must re-create the group if the queue lost its state).
        Sub s = new Sub(topic, group, consumer, batchSize, handler);
        subs.add(s);
        s.thread.start();
        return s;
    }

    private final class Sub implements Subscription {
        final String topic, group, consumer;
        final int batch;
        final BatchHandler handler;
        final Thread thread;
        volatile boolean stop;

        Sub(String topic, String group, String consumer, int batch, BatchHandler handler) {
            this.topic = topic; this.group = group; this.consumer = consumer; this.batch = batch; this.handler = handler;
            this.thread = new Thread(this::loop, "bus-" + topic + "-" + consumer);
            this.thread.setDaemon(true);
        }

        private void createGroup() throws IOException {
            try {
                redis.call("XGROUP", "CREATE", topic, group, "0", "MKSTREAM");
            } catch (RespClient.RedisException e) {
                if (!e.getMessage().startsWith("BUSYGROUP")) throw e;
            }
        }

        private void loop() {
            long backoff = 50;
            boolean groupReady = false;
            while (!stop) {
                try {
                    if (!groupReady) { createGroup(); groupReady = true; }
                    // 1) my own unacknowledged messages (left over from a failed batch or a crash), 2) messages of dead consumers,
                    // 3) new messages. Order matters: finishing old work first keeps the pending list from growing.
                    List<Object[]> entries = parse(redis.call("XREADGROUP", "GROUP", group, consumer, "COUNT", batch, "STREAMS", topic, "0"), true);
                    if (entries.isEmpty()) entries = parse(redis.call("XAUTOCLAIM", topic, group, consumer, claimIdleMs, "0-0", "COUNT", batch), false);
                    if (entries.isEmpty())
                        entries = parse(redis.callWithTimeout(blockMs + 3000, "XREADGROUP", "GROUP", group, consumer, "COUNT", batch,
                                "BLOCK", blockMs, "STREAMS", topic, ">"), true);
                    if (entries.isEmpty()) continue;

                    List<Message> msgs = new ArrayList<>(entries.size());
                    List<Object> ackCmd = new ArrayList<>(entries.size() + 3);
                    ackCmd.add("XACK"); ackCmd.add(topic); ackCmd.add(group);
                    for (Object[] e : entries) { msgs.add(new Message((String) e[1], (byte[]) e[2])); ackCmd.add(e[0]); }

                    handler.handle(msgs);
                    redis.call(ackCmd.toArray());
                    backoff = 50;
                } catch (InterruptedException e) {
                    return;
                } catch (Exception e) {
                    if (stop) return;
                    if (e.getMessage() != null && e.getMessage().startsWith("NOGROUP")) groupReady = false;   // queue restarted and lost the group
                    try { Thread.sleep(backoff); } catch (InterruptedException ie) { return; }
                    backoff = Math.min(backoff * 2, 2000);     // not acknowledged -> re-read from the pending list on the next loop
                }
            }
        }

        /** Parses XREADGROUP ([[stream, [[id,[f,v,..]],..]]]) or XAUTOCLAIM ([next, [[id,[f,v,..]],..], ..]) into {id, key, value}. */
        @SuppressWarnings("unchecked")
        private List<Object[]> parse(Object reply, boolean readGroup) {
            List<Object[]> out = new ArrayList<>();
            if (reply == null) return out;
            List<Object> rows;
            if (readGroup) {
                List<Object> streams = (List<Object>) reply;
                if (streams.isEmpty()) return out;
                rows = (List<Object>) ((List<Object>) streams.get(0)).get(1);
            } else {
                rows = (List<Object>) ((List<Object>) reply).get(1);
            }
            for (Object r : rows) {
                List<Object> row = (List<Object>) r;
                if (row.get(1) == null) continue;                    // entry was trimmed away
                String id = RespClient.str(row.get(0));
                List<Object> f = (List<Object>) row.get(1);
                String key = null; byte[] value = null;
                for (int i = 0; i + 1 < f.size(); i += 2) {
                    String name = RespClient.str(f.get(i));
                    if ("k".equals(name)) key = RespClient.str(f.get(i + 1));
                    else if ("v".equals(name)) value = (byte[]) f.get(i + 1);
                }
                out.add(new Object[]{id, key, value});
            }
            return out;
        }

        @Override public void close() { stop = true; thread.interrupt(); }
    }

    @SuppressWarnings("unchecked")
    @Override
    public long backlog(String topic, String group) {
        try {
            List<Object> groups = (List<Object>) redis.call("XINFO", "GROUPS", topic);
            for (Object g : groups) {
                List<Object> kv = (List<Object>) g;
                String name = null; long lag = 0, pending = 0;
                for (int i = 0; i + 1 < kv.size(); i += 2) {
                    String k = RespClient.str(kv.get(i));
                    Object v = kv.get(i + 1);
                    if ("name".equals(k)) name = RespClient.str(v);
                    else if ("lag".equals(k) && v instanceof Long) lag = (Long) v;
                    else if ("pending".equals(k) && v instanceof Long) pending = (Long) v;
                }
                if (group.equals(name)) return lag + pending;
            }
        } catch (Exception ignored) { }
        return -1;
    }

    @Override public void close() { for (Sub s : subs) s.close(); }
}
