package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.event.InvoiceLifecycleMachine;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Durable authoritative storage separating billing settlement, invoice lifecycle state,
 * and lifetime business idempotency from the eventually-consistent Redis leaderboard projection.
 */
public interface AuthoritativeRewardLedger {

    enum AwardStatus {
        AWARDED,
        CANCELLED
    }

    enum CheckResultStatus {
        NOT_FOUND,
        ALREADY_AWARDED,
        ALREADY_CANCELLED,
        COMPANY_CONFLICT
    }

    record InvoiceAwardRecord(
            String invoiceId,
            String companyId,
            AwardStatus status,
            long netPoints,
            Instant updatedAt,
            String lastEventId,
            long version,
            List<String> appliedTxIds
    ) {
        public InvoiceAwardRecord(
                String invoiceId,
                String companyId,
                AwardStatus status,
                long netPoints,
                Instant updatedAt,
                String lastEventId
        ) {
            this(invoiceId, companyId, status, netPoints, updatedAt, lastEventId, 1L, List.of());
        }

        public InvoiceLifecycleMachine.InvoiceLifecycleState toLifecycleState() {
            return new InvoiceLifecycleMachine.InvoiceLifecycleState(
                    invoiceId,
                    companyId,
                    status == AwardStatus.CANCELLED
                            ? InvoiceLifecycleMachine.LifecycleStatus.CANCELLED
                            : InvoiceLifecycleMachine.LifecycleStatus.ISSUED,
                    Math.max(1L, version),
                    Math.max(0L, netPoints),
                    appliedTxIds != null ? appliedTxIds : List.of(),
                    lastEventId,
                    updatedAt
            );
        }

        public static InvoiceAwardRecord fromLifecycleState(InvoiceLifecycleMachine.InvoiceLifecycleState state) {
            return new InvoiceAwardRecord(
                    state.invoiceId(),
                    state.companyId(),
                    state.status() == InvoiceLifecycleMachine.LifecycleStatus.CANCELLED
                            ? AwardStatus.CANCELLED
                            : AwardStatus.AWARDED,
                    state.netPoints(),
                    state.updatedAt(),
                    state.lastEventId(),
                    state.version(),
                    state.appliedTxIds()
            );
        }
    }

    record CheckResult(CheckResultStatus status, String existingCompanyId, long netPoints) {
    }

    record AuthoritativeBalance(
            String companyId,
            long settledPoints,
            Instant updatedAt
    ) {
    }

    boolean isEnabled();

    CheckResult checkInvoice(String invoiceId, String companyId, boolean isCancellation);

    void recordCommittedInvoices(List<InvoiceAwardRecord> records);

    boolean settleDelta(CompanyRewardDelta delta);

    default int settleDeltaBatch(List<CompanyRewardDelta> deltas) {
        if (deltas == null || deltas.isEmpty()) {
            return 0;
        }
        int settled = 0;
        for (CompanyRewardDelta delta : deltas) {
            if (settleDelta(delta)) {
                settled++;
            }
        }
        return settled;
    }

    default List<InvoiceLifecycleMachine.TransitionResult> evaluateAndStageLifecycleBatch(
            List<InvoiceIssuedEvent> events
    ) {
        if (events == null || events.isEmpty()) {
            return List.of();
        }
        List<InvoiceLifecycleMachine.TransitionResult> results = new ArrayList<>(events.size());
        Instant now = Instant.now();
        for (InvoiceIssuedEvent event : events) {
            Optional<InvoiceAwardRecord> existingOpt = findInvoiceAward(event.invoiceId());
            InvoiceLifecycleMachine.InvoiceLifecycleState existing =
                    existingOpt.map(InvoiceAwardRecord::toLifecycleState).orElse(null);
            results.add(InvoiceLifecycleMachine.transition(existing, event, now));
        }
        return results;
    }

    default void stagePendingManifest(DedupeLedger.DeltaManifest manifest) {
    }

    default void commitManifestInvoices(DedupeLedger.DeltaManifest manifest) {
        if (manifest == null || manifest.invoiceRecords() == null || manifest.invoiceRecords().isEmpty()) {
            return;
        }
        List<InvoiceAwardRecord> records = new ArrayList<>(manifest.invoiceRecords().size());
        for (DedupeLedger.ManifestInvoiceEntry entry : manifest.invoiceRecords()) {
            records.add(new InvoiceAwardRecord(
                    entry.invoiceId(),
                    entry.companyId(),
                    entry.cancelled() ? AwardStatus.CANCELLED : AwardStatus.AWARDED,
                    entry.netPoints(),
                    Instant.ofEpochMilli(entry.updatedAtMs()),
                    entry.lastEventId(),
                    entry.version(),
                    entry.appliedTxIds()
            ));
        }
        recordCommittedInvoices(records);
    }

    default List<DedupeLedger.DeltaManifest> findPendingManifests(int limit) {
        return List.of();
    }

    AuthoritativeBalance getBalance(String companyId);

    default List<AuthoritativeBalance> listBalances(int offset, int limit) {
        return List.of();
    }

    Optional<InvoiceAwardRecord> findInvoiceAward(String invoiceId);

    List<CompanySettlementResponse.SettlementAuditEntry> getRecentAuditEntries(String companyId, int limit);

    static AuthoritativeRewardLedger noop() {
        return NoopAuthoritativeRewardLedger.INSTANCE;
    }

    final class NoopAuthoritativeRewardLedger implements AuthoritativeRewardLedger {
        static final NoopAuthoritativeRewardLedger INSTANCE = new NoopAuthoritativeRewardLedger();

        private NoopAuthoritativeRewardLedger() {
        }

        @Override
        public boolean isEnabled() {
            return false;
        }

        @Override
        public CheckResult checkInvoice(String invoiceId, String companyId, boolean isCancellation) {
            return new CheckResult(CheckResultStatus.NOT_FOUND, "", 0L);
        }

        @Override
        public void recordCommittedInvoices(List<InvoiceAwardRecord> records) {
        }

        @Override
        public boolean settleDelta(CompanyRewardDelta delta) {
            return true;
        }

        @Override
        public int settleDeltaBatch(List<CompanyRewardDelta> deltas) {
            return deltas != null ? deltas.size() : 0;
        }

        @Override
        public AuthoritativeBalance getBalance(String companyId) {
            return new AuthoritativeBalance(companyId, 0L, null);
        }

        @Override
        public Optional<InvoiceAwardRecord> findInvoiceAward(String invoiceId) {
            return Optional.empty();
        }

        @Override
        public List<CompanySettlementResponse.SettlementAuditEntry> getRecentAuditEntries(String companyId, int limit) {
            return List.of();
        }
    }
}
