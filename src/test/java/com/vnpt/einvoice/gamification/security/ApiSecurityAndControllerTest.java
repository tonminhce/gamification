package com.vnpt.einvoice.gamification.security;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.api.DiscountResponse;
import com.vnpt.einvoice.gamification.api.InvoiceAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceBatchAcceptedResponse;
import com.vnpt.einvoice.gamification.api.LeaderboardResponse;
import com.vnpt.einvoice.gamification.exception.ApiExceptionHandler;
import com.vnpt.einvoice.gamification.invoice.InvoiceController;
import com.vnpt.einvoice.gamification.invoice.InvoiceEventPublisher;
import com.vnpt.einvoice.gamification.invoice.OutboxService;
import com.vnpt.einvoice.gamification.invoice.SimulationInvoiceController;
import com.vnpt.einvoice.gamification.leaderboard.CompanyController;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardController;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.ledger.AuthoritativeRewardLedger;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ApiSecurityAndControllerTest {

    @Test
    void enforcesServiceAndTenantAuthenticationAuthorizationHmacAndRateLimit() throws Exception {
        ApiSecurityProperties props = new ApiSecurityProperties();
        props.setEnabled(true);
        props.setServiceToken("svc-master-token-999");
        props.setTenantTokens(Map.of(
                "CO-ALPHA", "alpha-token-111",
                "CO-BETA", "beta-token-222"
        ));
        props.setHmacSecret("hmac-secret-key-xyz");
        props.setRequireHmacOnIngress(true);
        props.setRateLimitPerSecond(5);

        InvoiceEventPublisher publisher = mock(InvoiceEventPublisher.class);
        when(publisher.publish(any())).thenReturn(new InvoiceAcceptedResponse("INV-1", "CO-ALPHA", "e1", "DURABLE"));
        when(publisher.publishBatch(anyList())).thenReturn(new InvoiceBatchAcceptedResponse(1, "DURABLE"));
        when(publisher.publishCancellation(any())).thenReturn(new InvoiceAcceptedResponse("INV-1", "CO-ALPHA", "e2", "DURABLE"));

        LeaderboardService leaderboardService = mock(LeaderboardService.class);
        when(leaderboardService.discountWithSource("CO-ALPHA"))
                .thenReturn(new LeaderboardService.DiscountDecision(
                        new DiscountResponse("CO-ALPHA", 100L, 5), LeaderboardService.SOURCE_AUTHORITATIVE_LEDGER));
        when(leaderboardService.settlement("CO-ALPHA", 20))
                .thenReturn(new CompanySettlementResponse("CO-ALPHA", 100L, 5, "AUTHORITATIVE_LEDGER", Instant.now(), List.of()));
        when(leaderboardService.top(10)).thenReturn(new LeaderboardResponse(10, List.of()));

        MockMvc mvc = MockMvcBuilders.standaloneSetup(
                        new InvoiceController(publisher, OutboxService.disabled(), AuthoritativeRewardLedger.noop()),
                        new CompanyController(leaderboardService),
                        new LeaderboardController(leaderboardService)
                )
                .addFilters(new ApiSecurityFilter(props))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();

        // 1. Unauthenticated -> 401; wrong token -> 403
        mvc.perform(get("/api/companies/CO-ALPHA/discount"))
                .andExpect(status().isUnauthorized());
        mvc.perform(get("/api/companies/CO-ALPHA/discount").header("X-Service-Token", "bad-token"))
                .andExpect(status().isForbidden());

        // 2. Tenant isolation: CO-ALPHA token reads CO-ALPHA -> 200; reading CO-BETA -> 403
        mvc.perform(get("/api/companies/CO-ALPHA/discount").header("X-Service-Token", "alpha-token-111"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Balance-Source", "AUTHORITATIVE_LEDGER"));
        mvc.perform(get("/api/companies/CO-BETA/discount").header("X-Service-Token", "alpha-token-111"))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/leaderboard/top").param("limit", "10").header("X-Service-Token", "alpha-token-111"))
                .andExpect(status().isForbidden());

        // 3. HMAC-protected ingress: missing HMAC -> 401; valid HMAC for own tenant -> 202; cross-tenant batch -> 403
        String ts = Long.toString(Instant.now().getEpochSecond());
        String batchSig = ApiSecurityFilter.computeHmacSha256Hex("hmac-secret-key-xyz", "POST:/api/invoices/batch:" + ts);
        mvc.perform(post("/api/invoices/batch")
                        .header("X-Service-Token", "alpha-token-111")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"invoices\":[{\"invoiceId\":\"INV-1\",\"companyId\":\"CO-ALPHA\"}]}"))
                .andExpect(status().isUnauthorized());

        mvc.perform(post("/api/invoices/batch")
                        .header("X-Service-Token", "alpha-token-111")
                        .header("X-Service-Signature", batchSig)
                        .header("X-Service-Timestamp", ts)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"invoices\":[{\"invoiceId\":\"INV-1\",\"companyId\":\"CO-BETA\"}]}"))
                .andExpect(status().isForbidden());

        mvc.perform(post("/api/invoices/batch")
                        .header("X-Service-Token", "alpha-token-111")
                        .header("X-Service-Signature", batchSig)
                        .header("X-Service-Timestamp", ts)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"invoices\":[{\"invoiceId\":\"INV-1\",\"companyId\":\"CO-ALPHA\"}]}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("DURABLE"));

        // 4. Service token accesses global leaderboard & hits rate limit (429) on 6th call in 1s
        for (int i = 0; i < 5; i++) {
            mvc.perform(get("/api/leaderboard/top").param("limit", "10").header("X-Service-Token", "svc-master-token-999"))
                    .andExpect(status().isOk());
        }
        mvc.perform(get("/api/leaderboard/top").param("limit", "10").header("X-Service-Token", "svc-master-token-999"))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "1"));
    }

    @Test
    void simulationEndpointIsAbsentWhenSimulationEnabledIsFalse() {
        new ApplicationContextRunner()
                .withUserConfiguration(SimulationInvoiceController.class)
                .withBean(InvoiceEventPublisher.class, () -> mock(InvoiceEventPublisher.class))
                .withPropertyValues("app.ingress.simulation-enabled=false")
                .run(ctx -> assertFalse(ctx.containsBean("simulationInvoiceController")));
    }
}
