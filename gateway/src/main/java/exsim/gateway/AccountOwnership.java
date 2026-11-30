package exsim.gateway;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Account ownership, one gateway at a time (plan 8.2), as rows in Postgres judged by the
 * database clock. A gateway renews all its rows in one statement every ttl/3; a gateway
 * that cannot renew stops trading those accounts (it disconnects their sessions), so a
 * partitioned-but-alive gateway cannot keep trading an account that has moved.
 */
final class AccountOwnership implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(AccountOwnership.class);

    private static final String ACQUIRE = """
            INSERT INTO account_owner (account, gateway, expires_at)
            VALUES (?, ?, now() + ? * interval '1 millisecond')
            ON CONFLICT (account) DO UPDATE
              SET gateway = EXCLUDED.gateway, expires_at = EXCLUDED.expires_at
              WHERE account_owner.gateway = EXCLUDED.gateway OR account_owner.expires_at < now()
            RETURNING gateway""";
    private static final String RENEW =
            "UPDATE account_owner SET expires_at = now() + ? * interval '1 millisecond' WHERE gateway = ? RETURNING account";

    private final String url;
    private final Properties props = new Properties();
    private final String gatewayId;
    private final long ttlMillis;
    private final long localValidityNanos;
    private final Set<Long> owned = ConcurrentHashMap.newKeySet();
    private Connection conn;
    private volatile long validUntilNanos;

    AccountOwnership(String url, String user, String password, String gatewayId, long ttlMillis) {
        this.url = url;
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("connectTimeout", "2");
        props.setProperty("socketTimeout", "2");
        this.gatewayId = gatewayId;
        this.ttlMillis = ttlMillis;
        this.localValidityNanos = (ttlMillis - Math.max(200, ttlMillis / 5)) * 1_000_000L;
    }

    private Connection connection() throws SQLException {
        if (conn == null || conn.isClosed()) {
            conn = DriverManager.getConnection(url, props);
        }
        return conn;
    }

    /** Takes or renews ownership of one account. False if another gateway still owns it. */
    synchronized boolean acquire(long account) {
        long sentAt = System.nanoTime();
        try (PreparedStatement ps = connection().prepareStatement(ACQUIRE)) {
            ps.setLong(1, account);
            ps.setString(2, gatewayId);
            ps.setLong(3, ttlMillis);
            try (ResultSet rs = ps.executeQuery()) {
                boolean got = rs.next() && gatewayId.equals(rs.getString(1));
                if (got) {
                    owned.add(account);
                    if (validUntilNanos == 0 || owned.size() == 1) {
                        validUntilNanos = sentAt + localValidityNanos;
                    }
                }
                return got;
            }
        } catch (SQLException e) {
            closeQuietly();
            return false;
        }
    }

    /**
     * Renews every owned row. Accounts that came back missing were taken over (or the store is
     * unreachable past the lease): {@code onLost} is called for each.
     */
    synchronized void renew(LongConsumer onLost) {
        if (owned.isEmpty()) {
            return;
        }
        long sentAt = System.nanoTime();
        Set<Long> stillOwned = new HashSet<>();
        try (PreparedStatement ps = connection().prepareStatement(RENEW)) {
            ps.setLong(1, ttlMillis);
            ps.setString(2, gatewayId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    stillOwned.add(rs.getLong(1));
                }
            }
            validUntilNanos = sentAt + localValidityNanos;
        } catch (SQLException e) {
            closeQuietly();
            if (System.nanoTime() - validUntilNanos < 0) {
                return; // keep trading until local validity runs out
            }
            log.warn("ownership store unreachable past the lease: dropping {} accounts", owned.size());
        }
        for (Long a : Set.copyOf(owned)) {
            if (!stillOwned.contains(a)) {
                owned.remove(a);
                onLost.accept(a);
            }
        }
    }

    boolean owns(long account) {
        return owned.contains(account);
    }

    int ownedCount() {
        return owned.size();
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
    public synchronized void close() {
        closeQuietly();
    }
}
