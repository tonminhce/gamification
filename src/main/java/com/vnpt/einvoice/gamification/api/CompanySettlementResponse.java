package com.vnpt.einvoice.gamification.api;

import java.time.Instant;
import java.util.List;

/**
 * Authoritative settlement view for billing discount decisions, separated from eventually-consistent
 * Redis leaderboard projections.
 */
public record CompanySettlementResponse(
        String companyId,
        long settledPoints,
        int discountPercent,
        String balanceSource,
        Instant asOf,
        List<SettlementAuditEntry> recentEntries
) {
    public record SettlementAuditEntry(
            String entryId,
            String invoiceId,
            String entryType,
            long pointsDelta,
            long balanceAfter,
            Instant occurredAt
    ) {
    }
}
