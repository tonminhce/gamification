package com.vnpt.einvoice.gamification.ledger;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Partition-independent invoice deduplication ledger supporting a recoverable
 * {@code CLAIMED -> BIND_DELTA -> MANIFEST -> EMITTED} state machine so input topics can rescale
 * partitions without local state migration or double-award across crash recovery.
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

    default Map<String, String> bindDeltaBatch(List<BindDeltaRequest> requests) {
        Map<String, String> bound = new LinkedHashMap<>(requests.size());
        for (BindDeltaRequest request : requests) {
            bound.put(request.invoiceId(), request.deltaId());
        }
        return bound;
    }

    default Map<String, BoundDelta> bindDeltaBatchWithPoints(List<BindDeltaRequest> requests) {
        Map<String, String> legacy = bindDeltaBatch(requests);
        Map<String, BoundDelta> bound = new LinkedHashMap<>(requests.size());
        for (BindDeltaRequest request : requests) {
            String deltaId = legacy.getOrDefault(request.invoiceId(), request.deltaId());
            bound.put(request.invoiceId(), new BoundDelta(deltaId, request.deltaPoints()));
        }
        return bound;
    }

    default Map<String, BoundDelta> rebindUnmanifestedBatch(List<RebindDeltaRequest> requests) {
        Map<String, BoundDelta> rebound = new LinkedHashMap<>(requests.size());
        for (RebindDeltaRequest request : requests) {
            rebound.put(request.invoiceId(), new BoundDelta(request.newDeltaId(), 0L));
        }
        return rebound;
    }

    default Map<String, DeltaManifest> getManifests(Collection<String> deltaIds) {
        return Map.of();
    }

    default void putManifests(Collection<DeltaManifest> manifests, Duration ttl) {
    }

    default void releaseUnboundClaims(List<EmitRequest> requests) {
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

    record BindDeltaRequest(String invoiceId, String sourceId, String deltaId, long deltaPoints) {
        public BindDeltaRequest(String invoiceId, String sourceId, String deltaId) {
            this(invoiceId, sourceId, deltaId, 0L);
        }
    }

    record RebindDeltaRequest(String invoiceId, String sourceId, String expectedOldDeltaId, String newDeltaId) {
    }

    record BoundDelta(String deltaId, long deltaPoints) {
    }

    record ManifestInvoiceEntry(
            String invoiceId,
            String companyId,
            boolean cancelled,
            long netPoints,
            long version,
            List<String> appliedTxIds,
            String lastEventId,
            long updatedAtMs
    ) {
    }

    record DeltaManifest(
            String deltaId,
            String companyId,
            long deltaPoints,
            long windowStartMs,
            int invoiceCount,
            List<ManifestInvoiceEntry> invoiceRecords
    ) {
        public DeltaManifest(String deltaId, String companyId, long deltaPoints, long windowStartMs, int invoiceCount) {
            this(deltaId, companyId, deltaPoints, windowStartMs, invoiceCount, List.of());
        }

        public List<ManifestInvoiceEntry> safeInvoiceRecords() {
            return invoiceRecords != null ? invoiceRecords : List.of();
        }
    }

    record EmitRequest(String invoiceId, String sourceId) {
    }

    record ClaimResult(ClaimStatus status, String existingCompanyId, String storedDeltaId, long storedDeltaPoints) {
        public ClaimResult(ClaimStatus status, String existingCompanyId) {
            this(status, existingCompanyId, "", 0L);
        }

        public ClaimResult(ClaimStatus status, String existingCompanyId, String storedDeltaId) {
            this(status, existingCompanyId, storedDeltaId, 0L);
        }

        public boolean shouldEmit() {
            return status == ClaimStatus.CLAIMED_NEW || status == ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED;
        }

        public boolean hasStoredDeltaId() {
            return storedDeltaId != null && !storedDeltaId.isBlank();
        }
    }
}
