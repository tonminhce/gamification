package com.vnpt.einvoice.gamification.invoice;

import com.vnpt.einvoice.gamification.api.InvoiceAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceSimulationRequest;
import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * POC / load-test invoice simulation endpoint. Disabled in production profiles
 * ({@code app.ingress.simulation-enabled=false}) so unverified synthetic events cannot be
 * injected directly into production reward streams.
 */
@RestController
@RequestMapping("/api/invoices")
@ConditionalOnExpression("${app.roles.ingress-enabled:true} and ${app.ingress.simulation-enabled:true}")
public class SimulationInvoiceController {

    private final InvoiceEventPublisher publisher;

    public SimulationInvoiceController(InvoiceEventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping("/simulate")
    ResponseEntity<InvoiceAcceptedResponse> simulate(@Valid @RequestBody InvoiceSimulationRequest request) {
        return ResponseEntity.accepted().body(publisher.publish(request));
    }
}
