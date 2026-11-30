package com.vnpt.einvoice.gamification.invoice;

import com.vnpt.einvoice.gamification.api.ApiErrorResponse;
import com.vnpt.einvoice.gamification.api.InvoiceAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceAdjustmentRequest;
import com.vnpt.einvoice.gamification.api.InvoiceBatchAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceBatchRequest;
import com.vnpt.einvoice.gamification.api.InvoiceCancellationRequest;
import com.vnpt.einvoice.gamification.api.InvoiceDeliveryStatus;
import com.vnpt.einvoice.gamification.api.InvoiceSimulationRequest;
import com.vnpt.einvoice.gamification.api.InvoiceStatusResponse;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.ledger.AuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.security.ApiSecurityFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Optional;

/**
 * Trusted ingress endpoints for production invoice issuance, batch ingestion,
 * cancellation/reversal, and delivery lifecycle status queries.
 */
@Validated
@RestController
@RequestMapping("/api/invoices")
@ConditionalOnProperty(name = "app.roles.ingress-enabled", havingValue = "true", matchIfMissing = true)
public class InvoiceController {

    private final InvoiceEventPublisher publisher;
    private final OutboxService outboxService;
    private final AuthoritativeRewardLedger authoritativeLedger;

    public InvoiceController(InvoiceEventPublisher publisher) {
        this(publisher, OutboxService.disabled(), AuthoritativeRewardLedger.noop());
    }

    @Autowired
    public InvoiceController(
            InvoiceEventPublisher publisher,
            @Autowired(required = false) OutboxService outboxService,
            @Autowired(required = false) AuthoritativeRewardLedger authoritativeLedger
    ) {
        this.publisher = publisher;
        this.outboxService = outboxService != null ? outboxService : OutboxService.disabled();
        this.authoritativeLedger = authoritativeLedger != null ? authoritativeLedger : AuthoritativeRewardLedger.noop();
    }

    @PostMapping("/ingest")
    ResponseEntity<?> ingest(
            @Valid @RequestBody InvoiceSimulationRequest request,
            HttpServletRequest httpRequest
    ) {
        if (!isTenantAllowed(httpRequest, request.companyId())) {
            return forbiddenTenant(request.companyId());
        }
        return ResponseEntity.accepted().body(publisher.publish(request));
    }

    @PostMapping("/batch")
    ResponseEntity<?> batch(
            @Valid @RequestBody InvoiceBatchRequest request,
            HttpServletRequest httpRequest
    ) {
        String scopedTenant = scopedTenant(httpRequest);
        if (scopedTenant != null) {
            for (InvoiceSimulationRequest item : request.invoices()) {
                if (!scopedTenant.equals(item.companyId())) {
                    return forbiddenTenant(item.companyId());
                }
            }
        }
        return ResponseEntity.accepted().body(publisher.publishBatch(request.invoices()));
    }

    @PostMapping("/cancel")
    ResponseEntity<?> cancel(
            @Valid @RequestBody InvoiceCancellationRequest request,
            HttpServletRequest httpRequest
    ) {
        if (!isTenantAllowed(httpRequest, request.companyId())) {
            return forbiddenTenant(request.companyId());
        }
        return ResponseEntity.accepted().body(publisher.publishCancellation(request));
    }

    @PostMapping("/adjust")
    ResponseEntity<?> adjust(
            @Valid @RequestBody InvoiceAdjustmentRequest request,
            HttpServletRequest httpRequest
    ) {
        if (!isTenantAllowed(httpRequest, request.companyId())) {
            return forbiddenTenant(request.companyId());
        }
        return ResponseEntity.accepted().body(publisher.publishAdjustment(request));
    }

    @GetMapping("/{invoiceId}/status")
    ResponseEntity<?> status(
            @PathVariable @NotBlank @Size(max = EventValidation.MAX_ID_LENGTH) @Pattern(regexp = EventValidation.ID_REGEX) String invoiceId,
            HttpServletRequest httpRequest
    ) {
        Optional<AuthoritativeRewardLedger.InvoiceAwardRecord> awardOpt = authoritativeLedger.findInvoiceAward(invoiceId);
        if (awardOpt.isPresent()) {
            AuthoritativeRewardLedger.InvoiceAwardRecord award = awardOpt.get();
            if (!isTenantAllowed(httpRequest, award.companyId())) {
                return forbiddenTenant(award.companyId());
            }
            return ResponseEntity.ok(new InvoiceStatusResponse(
                    award.invoiceId(),
                    award.companyId(),
                    InvoiceDeliveryStatus.APPLIED,
                    award.netPoints(),
                    award.updatedAt(),
                    "Settled in authoritative reward ledger (" + award.status() + ")"
            ));
        }

        Optional<OutboxService.OutboxEntry> outboxOpt = outboxService.findLatestByInvoice(invoiceId);
        if (outboxOpt.isPresent()) {
            OutboxService.OutboxEntry entry = outboxOpt.get();
            if (!isTenantAllowed(httpRequest, entry.event().companyId())) {
                return forbiddenTenant(entry.event().companyId());
            }
            return ResponseEntity.ok(new InvoiceStatusResponse(
                    invoiceId,
                    entry.event().companyId(),
                    entry.status(),
                    0L,
                    entry.updatedAt(),
                    entry.detail()
            ));
        }

        return ResponseEntity.notFound().build();
    }

    private static String scopedTenant(HttpServletRequest request) {
        if (request == null) {
            return null;
        }
        Object attr = request.getAttribute(ApiSecurityFilter.CALLER_TENANT_ATTR);
        if (attr instanceof String tenant && !tenant.isBlank() && !"*".equals(tenant)) {
            return tenant;
        }
        return null;
    }

    private static boolean isTenantAllowed(HttpServletRequest request, String companyId) {
        String scoped = scopedTenant(request);
        return scoped == null || scoped.equals(companyId);
    }

    private static ResponseEntity<ApiErrorResponse> forbiddenTenant(String companyId) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(new ApiErrorResponse(
                Instant.now(),
                HttpStatus.FORBIDDEN.value(),
                HttpStatus.FORBIDDEN.getReasonPhrase(),
                "Caller principal is not authorized for companyId=" + companyId
        ));
    }
}
