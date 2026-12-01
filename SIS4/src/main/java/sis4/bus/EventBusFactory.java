package sis4.bus;

import sis4.Config;
import sis4.cache.RespClient;

public final class EventBusFactory {
    private EventBusFactory() {}

    public static EventBus create(Config cfg, RespClient redis) {
        String kind = cfg.str("BUS", "redis");
        if (kind.equals("kafka")) {
            try {
                // reflection keeps kafka-clients an optional dependency of the sandbox build and of the unit tests
                return (EventBus) Class.forName("sis4.bus.KafkaEventBus").getConstructor(Config.class).newInstance(cfg);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("BUS=kafka needs kafka-clients on the classpath: " + e, e);
            }
        }
        // BUS_REDIS_PORT lets the stand-in queue live on its OWN Redis, like Kafka is separate from the cache in production.
        RespClient busRedis = !cfg.str("BUS_REDIS_PORT", "").isEmpty()
                ? new RespClient(cfg.str("BUS_REDIS_HOST", cfg.str("REDIS_HOST", "127.0.0.1")), cfg.integer("BUS_REDIS_PORT", 6380),
                        cfg.integer("BUS_REDIS_POOL", 64), cfg.integer("REDIS_CONNECT_TIMEOUT_MS", 200), cfg.integer("BUS_REDIS_TIMEOUT_MS", 500), cfg.integer("REDIS_BORROW_TIMEOUT_MS", 100))
                : redis;
        return new RedisStreamEventBus(busRedis, cfg.lng("BUS_CLAIM_IDLE_MS", 30_000), cfg.integer("BUS_BLOCK_MS", 200), cfg.lng("BUS_MAXLEN", 1_000_000));
    }
}
