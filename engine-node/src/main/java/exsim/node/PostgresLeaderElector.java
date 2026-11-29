package exsim.node;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lease row per shard in Postgres. Expiry is judged by the database's clock, never a
 * node's. Locally, the lease counts as held until {@code ttl − margin} after the moment
 * the successful request was sent, measured on the monotonic clock.
 */
final class PostgresLeaderElector implements LeaderElector {
    private static final Logger log = LoggerFactory.getLogger(PostgresLeaderElector.class);

    private static final String ACQUIRE = """
            INSERT INTO engine_lease (shard, holder, expires_at)
            VALUES (?, ?, now() + ? * interval '1 millisecond')
            ON CONFLICT (shard) DO UPDATE
              SET holder = EXCLUDED.holder, expires_at = EXCLUDED.expires_at
              WHERE engine_lease.holder = EXCLUDED.holder OR engine_lease.expires_at < now()
            RETURNING holder""";
    private static final String RELEASE =
            "UPDATE engine_lease SET expires_at = now() WHERE shard = ? AND holder = ?";

    private final String url;
    private final Properties props = new Properties();
    private final int shard;
    private final String holder;
    private final long ttlMillis;
    private final long localValidityNanos;
    private Connection conn;
    private long validUntilNanos;
    private boolean warnedDown;

    PostgresLeaderElector(String url, String user, String password, int shard, String holder, long ttlMillis) {
        this.url = url;
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("connectTimeout", "2");
        props.setProperty("socketTimeout", "2");
        props.setProperty("loginTimeout", "2");
        this.shard = shard;
        this.holder = holder;
        this.ttlMillis = ttlMillis;
        this.localValidityNanos = (ttlMillis - Math.max(200, ttlMillis / 5)) * 1_000_000L;
    }

    private Connection connection() throws SQLException {
        if (conn == null || conn.isClosed()) {
            conn = DriverManager.getConnection(url, props);
            conn.setAutoCommit(true);
            if (warnedDown) {
                log.info("lease store reachable again");
                warnedDown = false;
            }
        }
        return conn;
    }

    @Override
    public boolean tryAcquire() {
        long sentAt = System.nanoTime();
        try (PreparedStatement ps = connection().prepareStatement(ACQUIRE)) {
            ps.setInt(1, shard);
            ps.setString(2, holder);
            ps.setLong(3, ttlMillis);
            try (ResultSet rs = ps.executeQuery()) {
                boolean got = rs.next() && holder.equals(rs.getString(1));
                validUntilNanos = got ? sentAt + localValidityNanos : 0;
                return got;
            }
        } catch (SQLException e) {
            if (!warnedDown) {
                log.warn("lease store unreachable: {}", e.getMessage());
                warnedDown = true;
            }
            closeQuietly();
            return held(); // keep whatever local validity is left; never extend it
        }
    }

    @Override
    public boolean held() {
        return validUntilNanos != 0 && System.nanoTime() - validUntilNanos < 0;
    }

    @Override
    public void release() {
        validUntilNanos = 0;
        try (PreparedStatement ps = connection().prepareStatement(RELEASE)) {
            ps.setInt(1, shard);
            ps.setString(2, holder);
            ps.executeUpdate();
        } catch (SQLException e) {
            log.warn("lease release failed: {}", e.getMessage());
        }
    }

    private void closeQuietly() {
        try {
            if (conn != null) {
                conn.close();
            }
        } catch (SQLException ignored) {
            // reconnect next time
        }
        conn = null;
    }

    @Override
    public void close() {
        closeQuietly();
    }
}
