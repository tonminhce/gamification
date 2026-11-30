package com.vnpt.einvoice.gamification.api;

import java.time.Instant;

/**
 * Delivery and settlement status response for an invoice reward event.
 */
public record InvoiceStatusResponse(
        String invoiceId,
        String companyId,
        InvoiceDeliveryStatus status,
        long netPoints,
        Instant updatedAt,
        String detail
) {
}
