package sis4.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import sis4.Config;

/** PostgreSQL access: pooled (HikariCP), batched writes (one commit per batch = group commit), idempotent inserts. */
public final class Db implements AutoCloseable {
    public record Delivery(String eventId, String recipientId, int channel, String templateId, byte[] payload, int attempts) {}
    public record StatusRow(String status, int attempts, long updatedAtMs) {}
    /** nextAttemptAtMs == null -> NULL (terminal state). */
    public record Update(String eventId, String status, int attempts, String providerId, Long nextAttemptAtMs) {}

    private final HikariDataSource ds;

    public Db(Config cfg) {
        HikariConfig h = new HikariConfig();
        h.setJdbcUrl("jdbc:postgresql://" + cfg.str("PG_HOST", "127.0.0.1") + ":" + cfg.integer("PG_PORT", 5432) + "/" + cfg.str("PG_DB", "sis4")
                + "?reWriteBatchedInserts=true&tcpKeepAlive=true");
        h.setUsername(cfg.str("PG_USER", "bench"));
        h.setPassword(cfg.str("PG_PASSWORD", ""));
        h.setMaximumPoolSize(cfg.integer("DB_POOL_SIZE", 16));
        h.setMinimumIdle(cfg.integer("DB_POOL_MIN_IDLE", 2));
        h.setConnectionTimeout(Math.max(250, cfg.lng("DB_CONNECT_TIMEOUT_MS", 500)));   // Hikari minimum is 250 ms
        h.setValidationTimeout(250);
        h.setInitializationFailTimeout(-1);       // the service must start even when the DB is down (it just reports not-ready)
        h.addDataSourceProperty("socketTimeout", Integer.toString(cfg.integer("DB_SOCKET_TIMEOUT_S", 5)));
        h.addDataSourceProperty("connectTimeout", "2");
        h.setPoolName("sis4-db");
        this.ds = new HikariDataSource(h);
    }

    public void initSchema() throws SQLException, IOException {
        String sql;
        try (InputStream in = Db.class.getResourceAsStream("/schema.sql")) {
            if (in == null) throw new IOException("schema.sql not on classpath");
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection c = ds.getConnection(); Statement st = c.createStatement()) { st.execute(sql); }
    }

    private static final String INSERT =
            "INSERT INTO deliveries(event_id, recipient_id, channel, template_id, payload, status, attempts, next_attempt_at) "
          + "VALUES (?,?,?,?,?, 'queued', 0, now() + interval '30 seconds') ON CONFLICT (event_id) DO NOTHING";

    /** Idempotent: a re-delivered message hits ON CONFLICT and changes nothing. Next_attempt_at = crash-recovery lease. */
    public void insertBatch(List<Delivery> ds_) throws SQLException {
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(INSERT)) {
            c.setAutoCommit(false);
            for (Delivery d : ds_) { bind(ps, d); ps.addBatch(); }
            ps.executeBatch();
            c.commit();
        }
    }

    /** Synchronous baseline path: one INSERT + commit per request. @return true if the row was newly created. */
    public boolean insertSync(Delivery d) throws SQLException {
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(INSERT)) {
            bind(ps, d);
            return ps.executeUpdate() == 1;
        }
    }

    private static void bind(PreparedStatement ps, Delivery d) throws SQLException {
        ps.setString(1, d.eventId()); ps.setString(2, d.recipientId()); ps.setShort(3, (short) d.channel());
        ps.setString(4, d.templateId()); ps.setBytes(5, d.payload());
    }

    /** Of these ids, which are still waiting for delivery (so a redelivered, already-sent message is skipped). */
    public Set<String> stillQueued(List<String> ids) throws SQLException {
        Set<String> out = new HashSet<>();
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT event_id FROM deliveries WHERE event_id = ANY(?) AND status IN ('queued','retry')")) {
            Array arr = c.createArrayOf("text", ids.toArray());
            ps.setArray(1, arr);
            try (ResultSet rs = ps.executeQuery()) { while (rs.next()) out.add(rs.getString(1)); }
        }
        return out;
    }

    public void applyUpdates(List<Update> ups) throws SQLException {
        if (ups.isEmpty()) return;
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "UPDATE deliveries SET status=?, attempts=?, provider_id=COALESCE(?, provider_id), next_attempt_at=?, updated_at=now() WHERE event_id=?")) {
            c.setAutoCommit(false);
            for (Update u : ups) {
                ps.setString(1, u.status()); ps.setInt(2, u.attempts()); ps.setString(3, u.providerId());
                if (u.nextAttemptAtMs() == null) ps.setNull(4, java.sql.Types.TIMESTAMP); else ps.setTimestamp(4, new Timestamp(u.nextAttemptAtMs()));
                ps.setString(5, u.eventId());
                ps.addBatch();
            }
            ps.executeBatch();
            c.commit();
        }
    }

    public StatusRow find(String eventId) throws SQLException {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT status, attempts, updated_at FROM deliveries WHERE event_id = ?")) {
            ps.setString(1, eventId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                return new StatusRow(rs.getString(1), rs.getInt(2), rs.getTimestamp(3).getTime());
            }
        }
    }

    /** Claims due rows with FOR UPDATE SKIP LOCKED (several workers never take the same row) and pushes next_attempt_at forward as a lease. */
    public List<Delivery> claimDueRetries(int limit, long leaseMs) throws SQLException {
        List<Delivery> out = new ArrayList<>();
        String sql = "UPDATE deliveries SET next_attempt_at = now() + (? * interval '1 millisecond') WHERE event_id IN ("
                + "SELECT event_id FROM deliveries WHERE status IN ('queued','retry') AND next_attempt_at <= now() "
                + "ORDER BY next_attempt_at LIMIT ? FOR UPDATE SKIP LOCKED) "
                + "RETURNING event_id, recipient_id, channel, template_id, payload, attempts";
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setLong(1, leaseMs); ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) out.add(new Delivery(rs.getString(1), rs.getString(2), rs.getInt(3), rs.getString(4), rs.getBytes(5), rs.getInt(6)));
            }
        }
        return out;
    }

    public boolean ping() {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement()) { st.execute("SELECT 1"); return true; }
        catch (Exception e) { return false; }
    }

    public int poolActive() { var m = ds.getHikariPoolMXBean(); return m == null ? 0 : m.getActiveConnections(); }
    public int poolWaiting() { var m = ds.getHikariPoolMXBean(); return m == null ? 0 : m.getThreadsAwaitingConnection(); }
    public int poolMax() { return ds.getMaximumPoolSize(); }

    @Override public void close() { ds.close(); }
}
