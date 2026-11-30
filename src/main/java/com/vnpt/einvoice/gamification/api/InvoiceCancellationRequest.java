package com.vnpt.einvoice.gamification.api;

import com.vnpt.einvoice.gamification.event.EventValidation;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Request to revoke/reverse reward points for a cancelled, replaced, or mis-issued invoice.
 */
public record InvoiceCancellationRequest(
        @NotBlank
        @Size(max = EventValidation.MAX_ID_LENGTH)
        @Pattern(regexp = EventValidation.ID_REGEX)
        String invoiceId,
        @NotBlank
        @Size(max = EventValidation.MAX_ID_LENGTH)
        @Pattern(regexp = EventValidation.ID_REGEX)
        String companyId,
        @Size(max = 128)
        String reason,
        @Min(1)
        Long invoiceVersion,
        @Size(max = EventValidation.MAX_ID_LENGTH)
        @Pattern(regexp = EventValidation.ID_REGEX)
        String businessTransactionId
) {
    public InvoiceCancellationRequest(String invoiceId, String companyId, String reason) {
        this(invoiceId, companyId, reason, null, null);
    }
}
