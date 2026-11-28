package com.vnpt.einvoice.gamification.ledger;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Partition-independent invoice deduplication ledger supporting a recoverable
 * {@code CLAIMED -> EMITTED} state machine so input topics can rescale partitions
 * without local state migration.
 */
public interface DedupeLedger {

    ClaimResult claim(String invoiceId, String companyId, String sourceId, Instant occurredAt, Duration ttl);

    void markEmitted(String invoiceId, String sourceId, Instant emittedAt);

    default List<ClaimResult> claimBatch(List<ClaimRequest> requests, Duration ttl) {
        List<ClaimResult> results = new ArrayList<>(requests.size());
        for (ClaimRequest request : requests) {
            results.add(claim(
                    request.invoiceId(),
                    request.companyId(),
                    request.sourceId(),
                    request.occurredAt(),
                    ttl
            ));
        }
        return results;
    }

    default void markEmittedBatch(List<EmitRequest> requests, Instant emittedAt) {
        for (EmitRequest request : requests) {
            markEmitted(request.invoiceId(), request.sourceId(), emittedAt);
        }
    }

    enum ClaimStatus {
        CLAIMED_NEW,
        RECOVERABLE_CLAIMED_UNEMITTED,
        DUPLICATE_EMITTED,
        CONFLICT,
        IN_FLIGHT_CLAIMED_BY_OTHER
    }

    record ClaimRequest(String invoiceId, String companyId, String sourceId, Instant occurredAt) {
    }

    record EmitRequest(String invoiceId, String sourceId) {
    }

    record ClaimResult(ClaimStatus status, String existingCompanyId) {
        public boolean shouldEmit() {
            return status == ClaimStatus.CLAIMED_NEW || status == ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED;
        }
    }
}
