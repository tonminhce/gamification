package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import jakarta.annotation.PreDestroy;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompressionType;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Persistent, zero-TTL RocksDB implementation of {@link AuthoritativeRewardLedger}.
 *
 * <p>Uses atomic {@link WriteBatch} across four column families ({@code invoice_awards},
 * {@code company_balances}, {@code settled_deltas}, and {@code audit_log}) so delta settlement,
 * balance updates, audit trails, and lifetime invoice claims survive restarts and Redis wipes
 * without TTL expiration.
 */
@Service
@ConditionalOnProperty(name = "app.ledger.authoritative-enabled", havingValue = "true")
public class RocksDbAuthoritativeRewardLedger implements AuthoritativeRewardLedger, AutoCloseable {

    static {
        RocksDB.loadLibrary();
    }

    private static final String CF_DEFAULT = "default";
    private static final String CF_INVOICE_AWARDS = "invoice_awards";
    private static final String CF_COMPANY_BALANCES = "company_balances";
    private static final String CF_SETTLED_DELTAS = "settled_deltas";
    private static final String CF_AUDIT_LOG = "audit_log";
    private static final byte[] APPLIED_MARKER = new byte[]{1};

    private final boolean syncWrites;
    private final RewardMetrics metrics;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final Object writeLock = new Object();
    private final AtomicLong auditSequence = new AtomicLong();

    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final RocksDB db;
    private final ColumnFamilyHandle defaultHandle;
    private final ColumnFamilyHandle invoiceAwardsHandle;
    private final ColumnFamilyHandle companyBalancesHandle;
    private final ColumnFamilyHandle settledDeltasHandle;
    private final ColumnFamilyHandle auditLogHandle;
    private final WriteOptions writeOptions;
    private volatile boolean closed;

    @Autowired
    public RocksDbAuthoritativeRewardLedger(
            @Value("${app.ledger.dir:./data/reward-ledger}") String ledgerDir,
            @Value("${app.ledger.sync-writes:false}") boolean syncWrites,
            RewardMetrics metrics
    ) {
        this.syncWrites = syncWrites;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        try {
            Path path = Path.of(ledgerDir);
            Files.createDirectories(path);

            this.cfOptions = new ColumnFamilyOptions().setCompressionType(CompressionType.LZ4_COMPRESSION);
            this.dbOptions = new DBOptions()
                    .setCreateIfMissing(true)
                    .setCreateMissingColumnFamilies(true);

            List<ColumnFamilyDescriptor> descriptors = List.of(
                    new ColumnFamilyDescriptor(CF_DEFAULT.getBytes(StandardCharsets.UTF_8), cfOptions),
                    new ColumnFamilyDescriptor(CF_INVOICE_AWARDS.getBytes(StandardCharsets.UTF_8), cfOptions),
                    new ColumnFamilyDescriptor(CF_COMPANY_BALANCES.getBytes(StandardCharsets.UTF_8), cfOptions),
                    new ColumnFamilyDescriptor(CF_SETTLED_DELTAS.getBytes(StandardCharsets.UTF_8), cfOptions),
                    new ColumnFamilyDescriptor(CF_AUDIT_LOG.getBytes(StandardCharsets.UTF_8), cfOptions)
            );
            List<ColumnFamilyHandle> handles = new ArrayList<>(descriptors.size());
            this.db = RocksDB.open(dbOptions, path.toAbsolutePath().toString(), descriptors, handles);
            this.defaultHandle = handles.get(0);
            this.invoiceAwardsHandle = handles.get(1);
            this.companyBalancesHandle = handles.get(2);
            this.settledDeltasHandle = handles.get(3);
            this.auditLogHandle = handles.get(4);
            this.writeOptions = new WriteOptions().setSync(this.syncWrites);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to initialize RocksDbAuthoritativeRewardLedger at " + ledgerDir, ex);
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
        synchronized (writeLock) {
            try (WriteBatch batch = new WriteBatch()) {
                for (InvoiceAwardRecord record : records) {
                    if (record == null || record.invoiceId() == null) {
                        continue;
                    }
                    byte[] key = record.invoiceId().getBytes(StandardCharsets.UTF_8);
                    byte[] val = jsonMapper.writeValueAsBytes(record);
                    batch.put(invoiceAwardsHandle, key, val);
                }
                db.write(writeOptions, batch);
            } catch (RocksDBException ex) {
                throw new IllegalStateException("Failed to persist invoice award records to authoritative ledger", ex);
            }
        }
    }

    @Override
    public boolean settleDelta(CompanyRewardDelta delta) {
        if (delta == null || delta.deltaId() == null || delta.deltaPoints() == 0L) {
            return false;
        }
        synchronized (writeLock) {
            byte[] deltaKey = delta.deltaId().getBytes(StandardCharsets.UTF_8);
            try {
                if (db.get(settledDeltasHandle, deltaKey) != null) {
                    return false;
                }
                byte[] companyKey = delta.companyId().getBytes(StandardCharsets.UTF_8);
                byte[] existingBalanceBytes = db.get(companyBalancesHandle, companyKey);
                long previousPoints = 0L;
                if (existingBalanceBytes != null) {
                    AuthoritativeBalance prev = jsonMapper.readValue(existingBalanceBytes, AuthoritativeBalance.class);
                    previousPoints = prev.settledPoints();
                }
                long nextPoints = Math.max(0L, previousPoints + delta.deltaPoints());
                Instant now = Instant.now();
                AuthoritativeBalance updated = new AuthoritativeBalance(delta.companyId(), nextPoints, now);

                String entryType = delta.deltaPoints() < 0L ? "REVERSAL" : "AWARD";
                long seq = auditSequence.incrementAndGet();
                String auditKeyStr = delta.companyId() + ":" + String.format("%020d", Long.MAX_VALUE - (now.toEpochMilli() * 1000L + (seq % 1000L))) + ":" + delta.deltaId();
                CompanySettlementResponse.SettlementAuditEntry auditEntry = new CompanySettlementResponse.SettlementAuditEntry(
                        delta.deltaId(),
                        delta.deltaId(),
                        entryType,
                        delta.deltaPoints(),
                        nextPoints,
                        now
                );

                try (WriteBatch batch = new WriteBatch()) {
                    batch.put(settledDeltasHandle, deltaKey, APPLIED_MARKER);
                    batch.put(companyBalancesHandle, companyKey, jsonMapper.writeValueAsBytes(updated));
                    batch.put(auditLogHandle, auditKeyStr.getBytes(StandardCharsets.UTF_8), jsonMapper.writeValueAsBytes(auditEntry));
                    db.write(writeOptions, batch);
                }
                if (delta.deltaPoints() < 0L) {
                    metrics.recordReversalProcessed();
                }
                return true;
            } catch (RocksDBException ex) {
                throw new IllegalStateException("Failed to settle delta in authoritative reward ledger: " + delta.deltaId(), ex);
            }
        }
    }

    @Override
    public AuthoritativeBalance getBalance(String companyId) {
        if (companyId == null || companyId.isBlank()) {
            return new AuthoritativeBalance("", 0L, null);
        }
        try {
            byte[] raw = db.get(companyBalancesHandle, companyId.getBytes(StandardCharsets.UTF_8));
            if (raw == null) {
                return new AuthoritativeBalance(companyId, 0L, null);
            }
            return jsonMapper.readValue(raw, AuthoritativeBalance.class);
        } catch (RocksDBException ex) {
            throw new IllegalStateException("Failed to read authoritative balance for " + companyId, ex);
        }
    }

    @Override
    public Optional<InvoiceAwardRecord> findInvoiceAward(String invoiceId) {
        if (invoiceId == null || invoiceId.isBlank()) {
            return Optional.empty();
        }
        try {
            byte[] raw = db.get(invoiceAwardsHandle, invoiceId.getBytes(StandardCharsets.UTF_8));
            if (raw == null) {
                return Optional.empty();
            }
            return Optional.of(jsonMapper.readValue(raw, InvoiceAwardRecord.class));
        } catch (RocksDBException ex) {
            throw new IllegalStateException("Failed to read invoice award record for " + invoiceId, ex);
        }
    }

    @Override
    public List<CompanySettlementResponse.SettlementAuditEntry> getRecentAuditEntries(String companyId, int limit) {
        if (companyId == null || companyId.isBlank() || limit <= 0) {
            return List.of();
        }
        byte[] prefix = (companyId + ":").getBytes(StandardCharsets.UTF_8);
        List<CompanySettlementResponse.SettlementAuditEntry> entries = new ArrayList<>(Math.min(limit, 100));
        try (RocksIterator iterator = db.newIterator(auditLogHandle)) {
            iterator.seek(prefix);
            while (iterator.isValid() && entries.size() < limit) {
                byte[] key = iterator.key();
                if (!startsWith(key, prefix)) {
                    break;
                }
                entries.add(jsonMapper.readValue(iterator.value(), CompanySettlementResponse.SettlementAuditEntry.class));
                iterator.next();
            }
        }
        return entries;
    }

    private static boolean startsWith(byte[] key, byte[] prefix) {
        if (key.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (key[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    @PreDestroy
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        synchronized (writeLock) {
            writeOptions.close();
            auditLogHandle.close();
            settledDeltasHandle.close();
            companyBalancesHandle.close();
            invoiceAwardsHandle.close();
            defaultHandle.close();
            db.close();
            cfOptions.close();
            dbOptions.close();
        }
    }
}
