package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Durable authoritative storage separating billing settlement & lifetime business idempotency
 * from the eventually-consistent Redis leaderboard projection.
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
            String lastEventId
    ) {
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

    AuthoritativeBalance getBalance(String companyId);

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
