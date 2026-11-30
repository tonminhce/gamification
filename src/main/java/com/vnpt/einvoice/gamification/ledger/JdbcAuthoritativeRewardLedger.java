package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Shared distributed SQL implementation of {@link AuthoritativeRewardLedger} backed by PostgreSQL
 * (or compatible JDBC database via HikariCP), ensuring Read API, Ingress/Streams, and Projector
 * pods observe one strongly consistent authoritative truth across scaling and Kubernetes rebalances.
 *
 * <p>Uses sorted-company {@code FOR UPDATE} row locking + single-transaction batched delta settlement
 * ({@link #settleDeltaBatch(List)}) to prevent cross-pod deadlocks and amortize {@code fsync} cost.
 */
@Service
@ConditionalOnExpression("${app.ledger.authoritative-enabled:false} and '${app.ledger.type:rocksdb}' == 'jdbc'")
public class JdbcAuthoritativeRewardLedger implements AuthoritativeRewardLedger, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(JdbcAuthoritativeRewardLedger.class);

    private static final String DDL_INVOICE_CLAIMS = """
            CREATE TABLE IF NOT EXISTS invoice_award_claims (
                invoice_id      VARCHAR(64) PRIMARY KEY,
                company_id      VARCHAR(64) NOT NULL,
                status          VARCHAR(16) NOT NULL,
                net_points      BIGINT NOT NULL CHECK (net_points >= 0),
                version         BIGINT NOT NULL DEFAULT 1,
                applied_tx_ids  TEXT NOT NULL DEFAULT '',
                last_tx_id      VARCHAR(64) NOT NULL DEFAULT '',
                last_event_id   VARCHAR(64) NOT NULL,
                awarded_at      TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
                cancelled_at    TIMESTAMP WITH TIME ZONE,
                updated_at      TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """;

    private static final String DDL_SETTLED_DELTAS = """
            CREATE TABLE IF NOT EXISTS settled_delta_ids (
                delta_id        VARCHAR(160) PRIMARY KEY,
                company_id      VARCHAR(64) NOT NULL,
                delta_points    BIGINT NOT NULL,
                settled_at      TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """;

    private static final String DDL_PENDING_MANIFESTS = """
            CREATE TABLE IF NOT EXISTS pending_emit_manifests (
                delta_id        VARCHAR(160) PRIMARY KEY,
                company_id      VARCHAR(64) NOT NULL,
                delta_points    BIGINT NOT NULL,
                window_start_ms BIGINT NOT NULL,
                payload         TEXT NOT NULL,
                status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                created_at      TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
                committed_at    TIMESTAMP WITH TIME ZONE
            )
            """;

    private static final String DDL_COMPANY_BALANCES = """
            CREATE TABLE IF NOT EXISTS company_reward_balances (
                company_id      VARCHAR(64) PRIMARY KEY,
                settled_points  BIGINT NOT NULL CHECK (settled_points >= 0),
                version         BIGINT NOT NULL DEFAULT 0,
                updated_at      TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """;

    private static final String DDL_AUDIT_ENTRIES = """
            CREATE TABLE IF NOT EXISTS reward_ledger_entries (
                entry_id        VARCHAR(160) PRIMARY KEY,
                company_id      VARCHAR(64) NOT NULL,
                invoice_id      VARCHAR(64),
                entry_type      VARCHAR(16) NOT NULL,
                points_delta    BIGINT NOT NULL CHECK (points_delta <> 0),
                balance_after   BIGINT NOT NULL CHECK (balance_after >= 0),
                idempotency_key VARCHAR(160) NOT NULL UNIQUE,
                created_at      TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """;

    private final DataSource dataSource;
    private final boolean ownsDataSource;
    private final RewardMetrics metrics;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private volatile boolean postgresDialect = true;

    public JdbcAuthoritativeRewardLedger(DataSource dataSource, RewardMetrics metrics) {
        this(dataSource, false, metrics, true);
    }

    @Autowired
    public JdbcAuthoritativeRewardLedger(
            @Value("${app.ledger.jdbc-url:jdbc:postgresql://localhost:5432/gamification}") String jdbcUrl,
            @Value("${app.ledger.jdbc-username:gamification}") String username,
            @Value("${app.ledger.jdbc-password:}") String password,
            @Value("${app.ledger.jdbc-max-pool-size:32}") int maxPoolSize,
            RewardMetrics metrics
    ) {
        this(createPool(jdbcUrl, username, password, maxPoolSize), true, metrics, true);
    }

    private JdbcAuthoritativeRewardLedger(
            DataSource dataSource,
            boolean ownsDataSource,
            RewardMetrics metrics,
            boolean initSchema
    ) {
        this.dataSource = dataSource;
        this.ownsDataSource = ownsDataSource;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        if (initSchema) {
            ensureSchema();
        }
    }

    private static DataSource createPool(String jdbcUrl, String username, String password, int maxPoolSize) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        if (username != null && !username.isBlank()) {
            config.setUsername(username);
        }
        if (password != null) {
            config.setPassword(password);
        }
        config.setMaximumPoolSize(Math.max(4, maxPoolSize));
        config.setMinimumIdle(Math.min(4, Math.max(1, maxPoolSize / 4)));
        config.setPoolName("reward-ledger-hikari");
        config.setAutoCommit(true);
        return new HikariDataSource(config);
    }

    private void ensureSchema() {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            String product = conn.getMetaData().getDatabaseProductName();
            this.postgresDialect = product != null && product.toLowerCase(java.util.Locale.ROOT).contains("postgresql");
            stmt.execute(DDL_INVOICE_CLAIMS);
            stmt.execute(DDL_SETTLED_DELTAS);
            stmt.execute(DDL_PENDING_MANIFESTS);
            stmt.execute(DDL_COMPANY_BALANCES);
            stmt.execute(DDL_AUDIT_ENTRIES);
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_reward_ledger_company_created ON reward_ledger_entries (company_id, created_at DESC)");
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to initialize JdbcAuthoritativeRewardLedger schema", ex);
        }
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public CheckResult checkInvoice(String invoiceId, String companyId, boolean isCancellation) {
        if (invoiceId == null || invoiceId.isBlank()) {
            return new CheckResult(CheckResultStatus.NOT_FOUND, "", 0L);
        }
        Optional<InvoiceAwardRecord> existingOpt = findInvoiceAward(invoiceId);
        if (existingOpt.isEmpty()) {
            return new CheckResult(CheckResultStatus.NOT_FOUND, "", 0L);
        }
        InvoiceAwardRecord existing = existingOpt.get();
        if (companyId != null && !companyId.equals(existing.companyId())) {
            return new CheckResult(CheckResultStatus.COMPANY_CONFLICT, existing.companyId(), existing.netPoints());
        }
        if (existing.status() == AwardStatus.CANCELLED) {
            return new CheckResult(CheckResultStatus.ALREADY_CANCELLED, existing.companyId(), existing.netPoints());
        }
        return new CheckResult(CheckResultStatus.ALREADY_AWARDED, existing.companyId(), existing.netPoints());
    }

    @Override
    public void recordCommittedInvoices(List<InvoiceAwardRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        String sql = postgresDialect
                ? """
                INSERT INTO invoice_award_claims (
                    invoice_id, company_id, status, net_points, version, applied_tx_ids, last_tx_id, last_event_id, updated_at, cancelled_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (invoice_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    net_points = EXCLUDED.net_points,
                    version = EXCLUDED.version,
                    applied_tx_ids = EXCLUDED.applied_tx_ids,
                    last_tx_id = EXCLUDED.last_tx_id,
                    last_event_id = EXCLUDED.last_event_id,
                    updated_at = EXCLUDED.updated_at,
                    cancelled_at = COALESCE(invoice_award_claims.cancelled_at, EXCLUDED.cancelled_at)
                WHERE EXCLUDED.version >= invoice_award_claims.version
                """
                : """
                MERGE INTO invoice_award_claims (
                    invoice_id, company_id, status, net_points, version, applied_tx_ids, last_tx_id, last_event_id, updated_at, cancelled_at
                ) KEY (invoice_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                for (InvoiceAwardRecord record : records) {
                    if (record == null || record.invoiceId() == null) {
                        continue;
                    }
                    Timestamp updatedTs = Timestamp.from(record.updatedAt() != null ? record.updatedAt() : Instant.now());
                    Timestamp cancelledTs = record.status() == AwardStatus.CANCELLED ? updatedTs : null;
                    String serializedTxIds = encodeTxIds(record.appliedTxIds());
                    String lastTx = (record.appliedTxIds() != null && !record.appliedTxIds().isEmpty())
                            ? record.appliedTxIds().getLast()
                            : "";
                    ps.setString(1, record.invoiceId());
                    ps.setString(2, record.companyId());
                    ps.setString(3, record.status().name());
                    ps.setLong(4, Math.max(0L, record.netPoints()));
                    ps.setLong(5, Math.max(1L, record.version()));
                    ps.setString(6, serializedTxIds);
                    ps.setString(7, lastTx);
                    ps.setString(8, record.lastEventId() != null ? record.lastEventId() : "");
                    ps.setTimestamp(9, updatedTs);
                    ps.setTimestamp(10, cancelledTs);
                    ps.addBatch();
                }
                ps.executeBatch();
                conn.commit();
            } catch (SQLException ex) {
                conn.rollback();
                throw ex;
            } finally {
                conn.setAutoCommit(prevAuto);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to persist invoice award records in JDBC authoritative ledger", ex);
        }
    }

    @Override
    public boolean settleDelta(CompanyRewardDelta delta) {
        if (delta == null || delta.deltaId() == null || delta.deltaPoints() == 0L) {
            return false;
        }
        return settleDeltaBatch(List.of(delta)) > 0;
    }

    @Override
    public int settleDeltaBatch(List<CompanyRewardDelta> deltas) {
        if (deltas == null || deltas.isEmpty()) {
            return 0;
        }
        List<CompanyRewardDelta> valid = new ArrayList<>(deltas.size());
        for (CompanyRewardDelta delta : deltas) {
            if (delta != null && delta.deltaId() != null && !delta.deltaId().isBlank() && delta.deltaPoints() != 0L) {
                valid.add(delta);
            }
        }
        if (valid.isEmpty()) {
            return 0;
        }

        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                Timestamp nowTs = Timestamp.from(Instant.now());
                List<CompanyRewardDelta> newlyAccepted = insertDeltaIdempotencyBatch(conn, valid, nowTs);
                if (newlyAccepted.isEmpty()) {
                    conn.commit();
                    return 0;
                }

                // Group by sorted companyId so multiple projector pods ALWAYS lock balance rows in deterministic order.
                TreeMap<String, List<CompanyRewardDelta>> byCompany = new TreeMap<>();
                for (CompanyRewardDelta d : newlyAccepted) {
                    byCompany.computeIfAbsent(d.companyId(), ignored -> new ArrayList<>()).add(d);
                }

                ensureCompanyBalanceRows(conn, byCompany.keySet(), nowTs);
                Map<String, Long> balances = lockAndFetchBalances(conn, byCompany.keySet());

                List<CompanyRewardDelta> auditDeltas = new ArrayList<>(newlyAccepted.size());
                List<Long> auditBalances = new ArrayList<>(newlyAccepted.size());
                int reversals = 0;

                String updateBalSql = "UPDATE company_reward_balances SET settled_points = ?, version = version + 1, updated_at = ? WHERE company_id = ?";
                try (PreparedStatement updPs = conn.prepareStatement(updateBalSql)) {
                    for (Map.Entry<String, List<CompanyRewardDelta>> entry : byCompany.entrySet()) {
                        String companyId = entry.getKey();
                        long running = balances.getOrDefault(companyId, 0L);
                        for (CompanyRewardDelta delta : entry.getValue()) {
                            running = Math.max(0L, running + delta.deltaPoints());
                            auditDeltas.add(delta);
                            auditBalances.add(running);
                            if (delta.deltaPoints() < 0L) {
                                reversals++;
                            }
                        }
                        updPs.setLong(1, running);
                        updPs.setTimestamp(2, nowTs);
                        updPs.setString(3, companyId);
                        updPs.addBatch();
                    }
                    updPs.executeBatch();
                }

                insertAuditEntries(conn, auditDeltas, auditBalances, nowTs);
                conn.commit();

                for (int i = 0; i < reversals; i++) {
                    metrics.recordReversalProcessed();
                }
                return newlyAccepted.size();
            } catch (SQLException ex) {
                conn.rollback();
                throw ex;
            } finally {
                conn.setAutoCommit(prevAuto);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to settle delta batch in JDBC authoritative ledger", ex);
        }
    }

    private List<CompanyRewardDelta> insertDeltaIdempotencyBatch(
            Connection conn,
            List<CompanyRewardDelta> candidates,
            Timestamp nowTs
    ) throws SQLException {
        Map<String, CompanyRewardDelta> unique = new LinkedHashMap<>(candidates.size());
        for (CompanyRewardDelta d : candidates) {
            unique.putIfAbsent(d.deltaId(), d);
        }
        Set<String> alreadySettled = fetchExistingDeltaIds(conn, unique.keySet());
        List<CompanyRewardDelta> ordered = new ArrayList<>(unique.size());
        for (CompanyRewardDelta d : unique.values()) {
            if (!alreadySettled.contains(d.deltaId())) {
                ordered.add(d);
            }
        }
        if (ordered.isEmpty()) {
            return List.of();
        }
        String sql = postgresDialect
                ? "INSERT INTO settled_delta_ids (delta_id, company_id, delta_points, settled_at) VALUES (?, ?, ?, ?) ON CONFLICT (delta_id) DO NOTHING"
                : "INSERT INTO settled_delta_ids (delta_id, company_id, delta_points, settled_at) VALUES (?, ?, ?, ?)";
        int[] counts;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (CompanyRewardDelta d : ordered) {
                ps.setString(1, d.deltaId());
                ps.setString(2, d.companyId());
                ps.setLong(3, d.deltaPoints());
                ps.setTimestamp(4, nowTs);
                ps.addBatch();
            }
            counts = ps.executeBatch();
        }
        List<CompanyRewardDelta> accepted = new ArrayList<>(ordered.size());
        for (int i = 0; i < ordered.size() && i < counts.length; i++) {
            if (counts[i] > 0 || counts[i] == Statement.SUCCESS_NO_INFO) {
                accepted.add(ordered.get(i));
            }
        }
        return accepted;
    }

    private static Set<String> fetchExistingDeltaIds(
            Connection conn,
            Set<String> candidateIds
    ) throws SQLException {
        if (candidateIds.isEmpty()) {
            return Set.of();
        }
        Set<String> existing = new HashSet<>();
        List<String> idList = new ArrayList<>(candidateIds);
        for (int start = 0; start < idList.size(); start += 500) {
            List<String> chunk = idList.subList(start, Math.min(idList.size(), start + 500));
            String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
            String sql = "SELECT delta_id FROM settled_delta_ids WHERE delta_id IN (" + placeholders + ")";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                for (int i = 0; i < chunk.size(); i++) {
                    ps.setString(i + 1, chunk.get(i));
                }
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        existing.add(rs.getString(1));
                    }
                }
            }
        }
        return existing;
    }

    private void ensureCompanyBalanceRows(
            Connection conn,
            Iterable<String> companyIds,
            Timestamp nowTs
    ) throws SQLException {
        if (postgresDialect) {
            String sql = "INSERT INTO company_reward_balances (company_id, settled_points, version, updated_at) VALUES (?, 0, 0, ?) ON CONFLICT (company_id) DO NOTHING";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                for (String companyId : companyIds) {
                    ps.setString(1, companyId);
                    ps.setTimestamp(2, nowTs);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            return;
        }

        List<String> allIds = new ArrayList<>();
        for (String id : companyIds) {
            allIds.add(id);
        }
        if (allIds.isEmpty()) {
            return;
        }
        Set<String> existing = new HashSet<>();
        String placeholders = String.join(",", Collections.nCopies(allIds.size(), "?"));
        try (PreparedStatement sel = conn.prepareStatement(
                "SELECT company_id FROM company_reward_balances WHERE company_id IN (" + placeholders + ")")) {
            for (int i = 0; i < allIds.size(); i++) {
                sel.setString(i + 1, allIds.get(i));
            }
            try (ResultSet rs = sel.executeQuery()) {
                while (rs.next()) {
                    existing.add(rs.getString(1));
                }
            }
        }
        try (PreparedStatement ins = conn.prepareStatement(
                "INSERT INTO company_reward_balances (company_id, settled_points, version, updated_at) VALUES (?, 0, 0, ?)")) {
            boolean any = false;
            for (String companyId : allIds) {
                if (!existing.contains(companyId)) {
                    ins.setString(1, companyId);
                    ins.setTimestamp(2, nowTs);
                    ins.addBatch();
                    any = true;
                }
            }
            if (any) {
                ins.executeBatch();
            }
        }
    }

    private Map<String, Long> lockAndFetchBalances(Connection conn, Iterable<String> sortedCompanyIds) throws SQLException {
        Map<String, Long> balances = new HashMap<>();
        String sql = "SELECT settled_points FROM company_reward_balances WHERE company_id = ? FOR UPDATE";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (String companyId : sortedCompanyIds) {
                ps.setString(1, companyId);
                try (ResultSet rs = ps.executeQuery()) {
                    balances.put(companyId, rs.next() ? rs.getLong(1) : 0L);
                }
            }
        }
        return balances;
    }

    private void insertAuditEntries(
            Connection conn,
            List<CompanyRewardDelta> deltas,
            List<Long> balancesAfter,
            Timestamp nowTs
    ) throws SQLException {
        String sql = postgresDialect
                ? """
                INSERT INTO reward_ledger_entries (
                    entry_id, company_id, invoice_id, entry_type, points_delta, balance_after, idempotency_key, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (idempotency_key) DO NOTHING
                """
                : """
                INSERT INTO reward_ledger_entries (
                    entry_id, company_id, invoice_id, entry_type, points_delta, balance_after, idempotency_key, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < deltas.size(); i++) {
                CompanyRewardDelta delta = deltas.get(i);
                long balanceAfter = balancesAfter.get(i);
                String entryType = delta.deltaPoints() < 0L ? "REVERSAL" : "AWARD";
                ps.setString(1, delta.deltaId());
                ps.setString(2, delta.companyId());
                ps.setString(3, delta.deltaId());
                ps.setString(4, entryType);
                ps.setLong(5, delta.deltaPoints());
                ps.setLong(6, balanceAfter);
                ps.setString(7, delta.deltaId());
                ps.setTimestamp(8, nowTs);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    @Override
    public void stagePendingManifest(DedupeLedger.DeltaManifest manifest) {
        if (manifest == null || manifest.deltaId() == null || manifest.deltaId().isBlank()) {
            return;
        }
        String sql = postgresDialect
                ? """
                INSERT INTO pending_emit_manifests (
                    delta_id, company_id, delta_points, window_start_ms, payload, status, created_at
                ) VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
                ON CONFLICT (delta_id) DO NOTHING
                """
                : """
                MERGE INTO pending_emit_manifests (
                    delta_id, company_id, delta_points, window_start_ms, payload, status, created_at
                ) KEY (delta_id) VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
                """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, manifest.deltaId());
            ps.setString(2, manifest.companyId());
            ps.setLong(3, manifest.deltaPoints());
            ps.setLong(4, manifest.windowStartMs());
            ps.setString(5, jsonMapper.writeValueAsString(manifest));
            ps.setTimestamp(6, Timestamp.from(Instant.now()));
            ps.executeUpdate();
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to stage pending emit manifest " + manifest.deltaId(), ex);
        }
    }

    @Override
    public void commitManifestInvoices(DedupeLedger.DeltaManifest manifest) {
        if (manifest == null) {
            return;
        }
        AuthoritativeRewardLedger.super.commitManifestInvoices(manifest);
        String markSql = "UPDATE pending_emit_manifests SET status = 'COMMITTED', committed_at = ? WHERE delta_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(markSql)) {
            ps.setTimestamp(1, Timestamp.from(Instant.now()));
            ps.setString(2, manifest.deltaId());
            ps.executeUpdate();
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to mark manifest committed: " + manifest.deltaId(), ex);
        }
    }

    @Override
    public List<DedupeLedger.DeltaManifest> findPendingManifests(int limit) {
        if (limit <= 0) {
            return List.of();
        }
        String sql = "SELECT payload FROM pending_emit_manifests WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT ?";
        List<DedupeLedger.DeltaManifest> manifests = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String json = rs.getString(1);
                    if (json != null && !json.isBlank()) {
                        manifests.add(jsonMapper.readValue(json, DedupeLedger.DeltaManifest.class));
                    }
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to query pending manifests", ex);
        }
        return manifests;
    }

    @Override
    public AuthoritativeBalance getBalance(String companyId) {
        if (companyId == null || companyId.isBlank()) {
            return new AuthoritativeBalance("", 0L, null);
        }
        String sql = "SELECT settled_points, updated_at FROM company_reward_balances WHERE company_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, companyId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return new AuthoritativeBalance(companyId, 0L, null);
                }
                long settled = rs.getLong(1);
                Timestamp ts = rs.getTimestamp(2);
                return new AuthoritativeBalance(companyId, settled, ts != null ? ts.toInstant() : null);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to query JDBC authoritative balance for " + companyId, ex);
        }
    }

    @Override
    public List<AuthoritativeBalance> listBalances(int offset, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        String sql = "SELECT company_id, settled_points, updated_at FROM company_reward_balances ORDER BY company_id ASC LIMIT ? OFFSET ?";
        List<AuthoritativeBalance> result = new ArrayList<>(Math.min(limit, 1024));
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, limit);
            ps.setInt(2, Math.max(0, offset));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp ts = rs.getTimestamp(3);
                    result.add(new AuthoritativeBalance(
                            rs.getString(1),
                            rs.getLong(2),
                            ts != null ? ts.toInstant() : null
                    ));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to list JDBC authoritative balances", ex);
        }
        return result;
    }

    @Override
    public Optional<InvoiceAwardRecord> findInvoiceAward(String invoiceId) {
        if (invoiceId == null || invoiceId.isBlank()) {
            return Optional.empty();
        }
        String sql = "SELECT company_id, status, net_points, version, applied_tx_ids, last_event_id, updated_at FROM invoice_award_claims WHERE invoice_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, invoiceId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                AwardStatus status = "CANCELLED".equalsIgnoreCase(rs.getString(2))
                        ? AwardStatus.CANCELLED
                        : AwardStatus.AWARDED;
                Timestamp ts = rs.getTimestamp(7);
                return Optional.of(new InvoiceAwardRecord(
                        invoiceId,
                        rs.getString(1),
                        status,
                        rs.getLong(3),
                        ts != null ? ts.toInstant() : Instant.now(),
                        rs.getString(6),
                        rs.getLong(4),
                        decodeTxIds(rs.getString(5))
                ));
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to read invoice award record for " + invoiceId, ex);
        }
    }

    @Override
    public List<CompanySettlementResponse.SettlementAuditEntry> getRecentAuditEntries(String companyId, int limit) {
        if (companyId == null || companyId.isBlank() || limit <= 0) {
            return List.of();
        }
        String sql = "SELECT entry_id, invoice_id, entry_type, points_delta, balance_after, created_at FROM reward_ledger_entries WHERE company_id = ? ORDER BY created_at DESC LIMIT ?";
        List<CompanySettlementResponse.SettlementAuditEntry> entries = new ArrayList<>(Math.min(limit, 100));
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, companyId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp ts = rs.getTimestamp(6);
                    entries.add(new CompanySettlementResponse.SettlementAuditEntry(
                            rs.getString(1),
                            rs.getString(2),
                            rs.getString(3),
                            rs.getLong(4),
                            rs.getLong(5),
                            ts != null ? ts.toInstant() : Instant.now()
                    ));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to read settlement audit entries for " + companyId, ex);
        }
        return entries;
    }

    private static String encodeTxIds(List<String> txIds) {
        if (txIds == null || txIds.isEmpty()) {
            return "";
        }
        return String.join(",", txIds);
    }

    private static List<String> decodeTxIds(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.asList(raw.split(","));
    }

    @PreDestroy
    @Override
    public void close() {
        if (ownsDataSource && dataSource instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception ex) {
                log.warn("Error closing HikariDataSource for JdbcAuthoritativeRewardLedger", ex);
            }
        }
    }
}
