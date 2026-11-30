package com.vnpt.einvoice.gamification.event;

import java.time.Instant;

/**
 * Canonical invoice lifecycle event supporting issuance ({@link #TYPE}), cancellation/reversal
 * ({@link #CANCELLED_TYPE}), and signed point adjustments ({@link #ADJUSTED_TYPE}), with optional
 * monotonic {@code invoiceVersion} and stable {@code businessTransactionId} for lifecycle
 * state-machine transitions.
 */
public record InvoiceIssuedEvent(
        String eventId,
        String eventType,
        int schemaVersion,
        String invoiceId,
        String companyId,
        Instant occurredAt,
        Long pointsDelta,
        Long invoiceVersion,
        String businessTransactionId
) {
    public static final String TYPE = "INVOICE_ISSUED";
    public static final String CANCELLED_TYPE = "INVOICE_CANCELLED";
    public static final String ADJUSTED_TYPE = "INVOICE_ADJUSTED";
    public static final int SCHEMA_VERSION = 1;
    public static final long DEFAULT_AWARD_POINTS = 10L;

    public InvoiceIssuedEvent(
            String eventId,
            String eventType,
            int schemaVersion,
            String invoiceId,
            String companyId,
            Instant occurredAt
    ) {
        this(eventId, eventType, schemaVersion, invoiceId, companyId, occurredAt, null, null, null);
    }

    public InvoiceIssuedEvent(
            String eventId,
            String eventType,
            int schemaVersion,
            String invoiceId,
            String companyId,
            Instant occurredAt,
            Long pointsDelta
    ) {
        this(eventId, eventType, schemaVersion, invoiceId, companyId, occurredAt, pointsDelta, null, null);
    }

    public long effectivePointsDelta() {
        if (pointsDelta != null) {
            return pointsDelta;
        }
        if (CANCELLED_TYPE.equals(eventType)) {
            return -DEFAULT_AWARD_POINTS;
        }
        return DEFAULT_AWARD_POINTS;
    }

    public boolean isReversalOrAdjustment() {
        return CANCELLED_TYPE.equals(eventType) || ADJUSTED_TYPE.equals(eventType);
    }

    public InvoiceIssuedEvent withEmittedPointsDelta(long resolvedDelta) {
        return new InvoiceIssuedEvent(
                eventId,
                eventType,
                schemaVersion,
                invoiceId,
                companyId,
                occurredAt,
                resolvedDelta,
                invoiceVersion,
                businessTransactionId
        );
    }

    /**
     * Stable business transition key used by {@link InvoiceLifecycleMachine}. For adjustments,
     * callers pass a deterministic {@code businessTransactionId} so transport retries carrying a
     * new HTTP {@code eventId} remain idempotent.
     */
    public String effectiveTransactionKey() {
        if (CANCELLED_TYPE.equals(eventType)) {
            if (businessTransactionId != null && !businessTransactionId.isBlank()) {
                return "CANCEL:" + businessTransactionId.trim();
            }
            return "CANCEL";
        }
        if (ADJUSTED_TYPE.equals(eventType)) {
            if (businessTransactionId != null && !businessTransactionId.isBlank()) {
                return "ADJ:" + businessTransactionId.trim();
            }
            if (eventId != null && !eventId.isBlank()) {
                return "ADJ:" + eventId.trim();
            }
            return "ADJ:" + effectivePointsDelta();
        }
        return "ISSUE";
    }

    /**
     * Scopes technical external-ledger key by action/transaction so issuance, cancellation, and
     * individual adjustments do not collide on a single flat key.
     */
    public String dedupeKey() {
        if (CANCELLED_TYPE.equals(eventType)) {
            return "CANCEL:" + invoiceId;
        }
        if (ADJUSTED_TYPE.equals(eventType)) {
            String suffix = (businessTransactionId != null && !businessTransactionId.isBlank())
                    ? businessTransactionId.trim()
                    : ((eventId != null && !eventId.isBlank()) ? eventId : Long.toString(effectivePointsDelta()));
            return "ADJ:" + invoiceId + ":" + suffix;
        }
        return invoiceId;
    }
}
