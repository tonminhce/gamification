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
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Persistent, zero-TTL RocksDB implementation of {@link AuthoritativeRewardLedger}.
 *
 * <p>Uses atomic batched {@link WriteBatch} across four column families ({@code invoice_awards},
 * {@code company_balances}, {@code settled_deltas}, and {@code audit_log}) plus pending manifest
 * recovery markers so single-node deployments settle whole batches with a single {@code fsync}.
 */
@Service
@ConditionalOnExpression("${app.ledger.authoritative-enabled:false} and '${app.ledger.type:rocksdb}' == 'rocksdb'")
public class RocksDbAuthoritativeRewardLedger implements AuthoritativeRewardLedger, AutoCloseable {

    static {
        RocksDB.loadLibrary();
    }

    private static final String CF_DEFAULT = "default";
    private static final String CF_INVOICE_AWARDS = "invoice_awards";
    private static final String CF_COMPANY_BALANCES = "company_balances";
    private static final String CF_SETTLED_DELTAS = "settled_deltas";
    private static final String CF_AUDIT_LOG = "audit_log";
    private static final String PENDING_MANIFEST_PREFIX = "pm:";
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
        return settleDeltaBatch(List.of(delta)) > 0;
    }

    @Override
    public int settleDeltaBatch(List<CompanyRewardDelta> deltas) {
        if (deltas == null || deltas.isEmpty()) {
            return 0;
        }
        synchronized (writeLock) {
            try (WriteBatch batch = new WriteBatch()) {
                Set<String> seenInBatch = new LinkedHashSet<>(deltas.size());
                Map<String, Long> balanceCache = new HashMap<>();
                Map<String, AuthoritativeBalance> updatedCompanies = new HashMap<>();
                int settledCount = 0;
                int reversals = 0;
                Instant now = Instant.now();

                for (CompanyRewardDelta delta : deltas) {
                    if (delta == null || delta.deltaId() == null || delta.deltaId().isBlank() || delta.deltaPoints() == 0L) {
                        continue;
                    }
                    if (!seenInBatch.add(delta.deltaId())) {
                        continue;
                    }
                    byte[] deltaKey = delta.deltaId().getBytes(StandardCharsets.UTF_8);
                    if (db.get(settledDeltasHandle, deltaKey) != null) {
                        continue;
                    }
                    long previousPoints = balanceCache.computeIfAbsent(delta.companyId(), cid -> {
                        try {
                            byte[] raw = db.get(companyBalancesHandle, cid.getBytes(StandardCharsets.UTF_8));
                            if (raw == null) {
                                return 0L;
                            }
                            return jsonMapper.readValue(raw, AuthoritativeBalance.class).settledPoints();
                        } catch (RocksDBException ex) {
                            throw new IllegalStateException("Failed to read balance for " + cid, ex);
                        }
                    });
                    long nextPoints = Math.max(0L, previousPoints + delta.deltaPoints());
                    balanceCache.put(delta.companyId(), nextPoints);
                    updatedCompanies.put(delta.companyId(), new AuthoritativeBalance(delta.companyId(), nextPoints, now));

                    String entryType = delta.deltaPoints() < 0L ? "REVERSAL" : "AWARD";
                    long seq = auditSequence.incrementAndGet();
                    String auditKeyStr = delta.companyId() + ":"
                            + String.format("%020d", Long.MAX_VALUE - (now.toEpochMilli() * 1000L + (seq % 1000L)))
                            + ":" + delta.deltaId();
                    CompanySettlementResponse.SettlementAuditEntry auditEntry = new CompanySettlementResponse.SettlementAuditEntry(
                            delta.deltaId(),
                            delta.deltaId(),
                            entryType,
                            delta.deltaPoints(),
                            nextPoints,
                            now
                    );

                    batch.put(settledDeltasHandle, deltaKey, APPLIED_MARKER);
                    batch.put(auditLogHandle, auditKeyStr.getBytes(StandardCharsets.UTF_8), jsonMapper.writeValueAsBytes(auditEntry));
                    settledCount++;
                    if (delta.deltaPoints() < 0L) {
                        reversals++;
                    }
                }

                if (settledCount == 0) {
                    return 0;
                }
                for (Map.Entry<String, AuthoritativeBalance> entry : updatedCompanies.entrySet()) {
                    batch.put(
                            companyBalancesHandle,
                            entry.getKey().getBytes(StandardCharsets.UTF_8),
                            jsonMapper.writeValueAsBytes(entry.getValue())
                    );
                }
                db.write(writeOptions, batch);
                for (int i = 0; i < reversals; i++) {
                    metrics.recordReversalProcessed();
                }
                return settledCount;
            } catch (RocksDBException ex) {
                throw new IllegalStateException("Failed to settle delta batch in RocksDB authoritative reward ledger", ex);
            }
        }
    }

    @Override
    public void stagePendingManifest(DedupeLedger.DeltaManifest manifest) {
        if (manifest == null || manifest.deltaId() == null || manifest.deltaId().isBlank()) {
            return;
        }
        synchronized (writeLock) {
            try {
                byte[] key = (PENDING_MANIFEST_PREFIX + manifest.deltaId()).getBytes(StandardCharsets.UTF_8);
                db.put(defaultHandle, writeOptions, key, jsonMapper.writeValueAsBytes(manifest));
            } catch (RocksDBException ex) {
                throw new IllegalStateException("Failed to stage pending manifest in RocksDB ledger: " + manifest.deltaId(), ex);
            }
        }
    }

    @Override
    public void commitManifestInvoices(DedupeLedger.DeltaManifest manifest) {
        if (manifest == null) {
            return;
        }
        AuthoritativeRewardLedger.super.commitManifestInvoices(manifest);
        synchronized (writeLock) {
            try {
                byte[] key = (PENDING_MANIFEST_PREFIX + manifest.deltaId()).getBytes(StandardCharsets.UTF_8);
                db.delete(defaultHandle, writeOptions, key);
            } catch (RocksDBException ex) {
                throw new IllegalStateException("Failed to remove committed pending manifest: " + manifest.deltaId(), ex);
            }
        }
    }

    @Override
    public List<DedupeLedger.DeltaManifest> findPendingManifests(int limit) {
        if (limit <= 0) {
            return List.of();
        }
        byte[] prefix = PENDING_MANIFEST_PREFIX.getBytes(StandardCharsets.UTF_8);
        List<DedupeLedger.DeltaManifest> result = new ArrayList<>();
        try (RocksIterator it = db.newIterator(defaultHandle)) {
            it.seek(prefix);
            while (it.isValid() && result.size() < limit) {
                if (!startsWith(it.key(), prefix)) {
                    break;
                }
                result.add(jsonMapper.readValue(it.value(), DedupeLedger.DeltaManifest.class));
                it.next();
            }
        }
        return result;
    }

    @Override
    public List<AuthoritativeBalance> listBalances(int offset, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        List<AuthoritativeBalance> balances = new ArrayList<>();
        int skipped = 0;
        try (RocksIterator it = db.newIterator(companyBalancesHandle)) {
            it.seekToFirst();
            while (it.isValid() && balances.size() < limit) {
                if (skipped < offset) {
                    skipped++;
                } else {
                    balances.add(jsonMapper.readValue(it.value(), AuthoritativeBalance.class));
                }
                it.next();
            }
        }
        return balances;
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
