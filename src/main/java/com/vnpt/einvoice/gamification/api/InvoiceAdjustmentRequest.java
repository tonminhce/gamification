package com.vnpt.einvoice.gamification.api;

import com.vnpt.einvoice.gamification.event.EventValidation;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Signed point adjustment request requiring a stable {@code businessTransactionId} so transport
 * retries with different HTTP {@code eventId}s never double-apply adjustments.
 */
public record InvoiceAdjustmentRequest(
        @NotBlank
        @Size(max = EventValidation.MAX_ID_LENGTH)
        @Pattern(regexp = EventValidation.ID_REGEX)
        String invoiceId,
        @NotBlank
        @Size(max = EventValidation.MAX_ID_LENGTH)
        @Pattern(regexp = EventValidation.ID_REGEX)
        String companyId,
        @NotNull
        Long pointsDelta,
        @NotBlank
        @Size(max = EventValidation.MAX_ID_LENGTH)
        @Pattern(regexp = EventValidation.ID_REGEX)
        String businessTransactionId,
        @Min(1)
        Long invoiceVersion
) {
}
