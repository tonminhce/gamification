package com.vnpt.einvoice.gamification.event;

import java.time.Instant;

/**
 * Canonical invoice lifecycle event supporting issuance ({@link #TYPE}), cancellation/reversal
 * ({@link #CANCELLED_TYPE}), and signed point adjustments ({@link #ADJUSTED_TYPE}).
 */
public record InvoiceIssuedEvent(
        String eventId,
        String eventType,
        int schemaVersion,
        String invoiceId,
        String companyId,
        Instant occurredAt,
        Long pointsDelta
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
        this(eventId, eventType, schemaVersion, invoiceId, companyId, occurredAt, null);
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

    /**
     * Scopes technical deduplication key by business action so an {@code INVOICE_CANCELLED}
     * event for a previously issued invoice is not dropped as an issuance duplicate.
     */
    public String dedupeKey() {
        if (CANCELLED_TYPE.equals(eventType)) {
            return "CANCEL:" + invoiceId;
        }
        if (ADJUSTED_TYPE.equals(eventType)) {
            String suffix = (eventId != null && !eventId.isBlank()) ? eventId : Long.toString(effectivePointsDelta());
            return "ADJ:" + invoiceId + ":" + suffix;
        }
        return invoiceId;
    }
}
