package com.vnpt.einvoice.gamification.invoice;

import com.vnpt.einvoice.gamification.api.InvoiceAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceBatchAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceCancellationRequest;
import com.vnpt.einvoice.gamification.api.InvoiceDeliveryStatus;
import com.vnpt.einvoice.gamification.api.InvoiceSimulationRequest;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.exception.EventPublishException;
import com.vnpt.einvoice.gamification.exception.OverloadException;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InvoiceEventPublisherTest {

    @Mock
    KafkaTemplate<String, InvoiceIssuedEvent> kafkaTemplate;

    @Test
    void publishesWithInvoiceIdAsKafkaKey() {
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-1"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(kafkaTemplate, "invoice-events");

        InvoiceAcceptedResponse response = publisher.publish(
                new InvoiceSimulationRequest("INV-1", "COMPANY-A")
        );

        ArgumentCaptor<InvoiceIssuedEvent> captor = ArgumentCaptor.forClass(InvoiceIssuedEvent.class);
        org.mockito.Mockito.verify(kafkaTemplate)
                .send(eq("invoice-events"), eq("INV-1"), captor.capture());
        assertEquals("INV-1", captor.getValue().invoiceId());
        assertEquals(InvoiceIssuedEvent.TYPE, captor.getValue().eventType());
        assertEquals("PUBLISHING", response.status());
    }

    @Test
    void publishesEveryInvoiceInABatch() {
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(kafkaTemplate, "invoice-events");
        List<InvoiceSimulationRequest> requests = List.of(
                new InvoiceSimulationRequest("INV-1", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-2", "COMPANY-B")
        );

        InvoiceBatchAcceptedResponse response = publisher.publishBatch(requests);

        verify(kafkaTemplate, times(2)).send(eq("invoice-events"), any(), any());
        assertEquals(2, response.acceptedCount());
        assertEquals("PUBLISHING", response.status());
    }

    @Test
    void mapsSynchronousKafkaFailureToApiFailure() {
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-1"), any()))
                .thenThrow(new KafkaException("broker unavailable"));
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(kafkaTemplate, "invoice-events");

        assertThrows(EventPublishException.class,
                () -> publisher.publish(new InvoiceSimulationRequest("INV-1", "COMPANY-A")));
    }

    @Test
    void rejectsRequestsWithOverloadExceptionWhenInFlightCapIsReached() {
        CompletableFuture<org.springframework.kafka.support.SendResult<String, InvoiceIssuedEvent>> pending =
                new CompletableFuture<>();
        when(kafkaTemplate.send(eq("invoice-events"), any(), any())).thenReturn(pending);
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                1,
                RewardMetrics.noop()
        );

        publisher.publish(new InvoiceSimulationRequest("INV-1", "COMPANY-A"));
        assertThrows(OverloadException.class,
                () -> publisher.publish(new InvoiceSimulationRequest("INV-2", "COMPANY-A")));

        pending.complete(null);
        InvoiceAcceptedResponse afterRelease = publisher.publish(new InvoiceSimulationRequest("INV-3", "COMPANY-A"));
        assertEquals("PUBLISHING", afterRelease.status());
    }

    @Test
    void publishBatchRejectsWithOverloadExceptionWithoutLeakingPermits() {
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> p1 = new CompletableFuture<>();
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> p2 = new CompletableFuture<>();
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(p1)
                .thenReturn(p2)
                .thenReturn(CompletableFuture.completedFuture(null));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate, "invoice-events", 2, new RewardMetrics(registry)
        );

        publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-1", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-2", "COMPANY-B")
        ));

        assertThrows(OverloadException.class, () -> publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-3", "COMPANY-C")
        )));
        assertEquals(1.0, registry.counter("gamification.invoice.rejected.overload").count());

        p1.complete(null);
        p2.complete(null);

        InvoiceBatchAcceptedResponse recovered = publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-3", "COMPANY-C"),
                new InvoiceSimulationRequest("INV-4", "COMPANY-D")
        ));
        assertEquals(2, recovered.acceptedCount());
    }

    @Test
    void publishBatchPartialKafkaFailureReleasesPermitsAndTracksExactCounts() {
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> pendingFirst = new CompletableFuture<>();
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(pendingFirst)
                .thenThrow(new KafkaException("broker send failed"))
                .thenReturn(CompletableFuture.completedFuture(null));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate, "invoice-events", 3, new RewardMetrics(registry)
        );

        assertThrows(EventPublishException.class, () -> publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-1", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-2", "COMPANY-B"),
                new InvoiceSimulationRequest("INV-3", "COMPANY-C")
        )));

        assertEquals(1.0, registry.counter("gamification.invoice.accepted").count());
        assertEquals(2.0, registry.counter("gamification.invoice.publish.failed").count());
        // Permits stay held until the already-dispatched in-flight future settles
        assertThrows(OverloadException.class,
                () -> publisher.publish(new InvoiceSimulationRequest("INV-4", "COMPANY-D")));

        pendingFirst.complete(null);
        assertEquals(1.0, registry.counter("gamification.invoice.published").count());

        InvoiceBatchAcceptedResponse afterRecovery = publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-5", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-6", "COMPANY-B"),
                new InvoiceSimulationRequest("INV-7", "COMPANY-C")
        ));
        assertEquals(3, afterRecovery.acceptedCount());
        assertEquals(4.0, registry.counter("gamification.invoice.accepted").count());
        assertEquals(4.0, registry.counter("gamification.invoice.published").count());
        assertEquals(2.0, registry.counter("gamification.invoice.publish.failed").count());
    }

    @Test
    void publishBatchRecordsAsyncFailureAndReleasesPermits() {
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-1"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-2"), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("async broker error")));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate, "invoice-events", 2, new RewardMetrics(registry)
        );

        InvoiceBatchAcceptedResponse response = publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-1", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-2", "COMPANY-B")
        ));

        assertEquals(2, response.acceptedCount());
        assertEquals(2.0, registry.counter("gamification.invoice.accepted").count());
        assertEquals(1.0, registry.counter("gamification.invoice.published").count());
        assertEquals(1.0, registry.counter("gamification.invoice.publish.failed").count());

        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-3"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        assertEquals("PUBLISHING", publisher.publish(new InvoiceSimulationRequest("INV-3", "COMPANY-C")).status());
    }

    @Test
    void brokerAckPartialFailureDoesNotRecordAcceptedOrPublishedExceedingAccepted() {
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-1"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-2"), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker ack failure")));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                2,
                new RewardMetrics(registry),
                new PublishCircuitBreaker(true, 5, 5_000L, 1),
                InvoiceEventPublisher.AckMode.BROKER_ACK,
                500L
        );

        assertThrows(EventPublishException.class, () -> publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-1", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-2", "COMPANY-B")
        )));

        assertEquals(0.0, registry.counter("gamification.invoice.accepted").count());
        assertEquals(0.0, registry.counter("gamification.invoice.published").count());
        assertEquals(1.0, registry.counter("gamification.invoice.publish.failed").count());

        // Permits are fully released so a subsequent batch succeeds and increments both accepted and published
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        InvoiceBatchAcceptedResponse ok = publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-3", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-4", "COMPANY-B")
        ));
        assertEquals("DURABLE", ok.status());
        assertEquals(2.0, registry.counter("gamification.invoice.accepted").count());
        assertEquals(2.0, registry.counter("gamification.invoice.published").count());
    }

    @Test
    void brokerAckTimeoutDoesNotCountDelayedCompletionAsPublished() {
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> delayed = new CompletableFuture<>();
        when(kafkaTemplate.send(eq("invoice-events"), any(), any())).thenReturn(delayed);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                2,
                new RewardMetrics(registry),
                PublishCircuitBreaker.noop(),
                InvoiceEventPublisher.AckMode.BROKER_ACK,
                100L
        );

        assertThrows(EventPublishException.class, () -> publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-SLOW-1", "COMPANY-A"),
                new InvoiceSimulationRequest("INV-SLOW-2", "COMPANY-B")
        )));

        delayed.complete(null);
        assertEquals(0.0, registry.counter("gamification.invoice.accepted").count());
        assertEquals(0.0, registry.counter("gamification.invoice.published").count());
    }

    @Test
    void halfOpenNonKafkaThrowableOnFirstSendReleasesProbeWithoutFalselyReopeningCircuit() throws Exception {
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-TRIP"), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 1, 60L, 1);
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                2,
                new RewardMetrics(registry),
                breaker,
                InvoiceEventPublisher.AckMode.BROKER_ACK,
                500L
        );

        assertThrows(EventPublishException.class,
                () -> publisher.publish(new InvoiceSimulationRequest("INV-TRIP", "CO-1")));
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());

        Thread.sleep(80L);
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-BUG"), any()))
                .thenThrow(new IllegalStateException("unexpected NPE before send"));

        assertThrows(IllegalStateException.class, () -> publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-BUG", "CO-1"),
                new InvoiceSimulationRequest("INV-NEXT", "CO-1")
        )));

        // Circuit stays HALF_OPEN with probe slot released (halfOpenInFlight == 0), NOT reopened!
        assertEquals(PublishCircuitBreaker.State.HALF_OPEN, breaker.currentState());
        assertEquals(0, breaker.snapshot().halfOpenInFlight());

        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-RECOVER"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        InvoiceBatchAcceptedResponse recovered = publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-RECOVER", "CO-1")
        ));
        assertEquals("DURABLE", recovered.status());
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());

        // Verify publishLatency publishes Prometheus histogram buckets (.publishPercentileHistogram())
        PrometheusMeterRegistry promRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        RewardMetrics promMetrics = new RewardMetrics(promRegistry);
        promMetrics.recordPublished(1_000_000L);
        String scraped = promRegistry.scrape();
        assertTrue(scraped.contains("gamification_invoice_publish_latency_seconds_bucket"));
    }

    @Test
    void lagAwareBackpressureGuardShedsTrafficWithRetryAfterAndRecovers(@TempDir Path tempDir) {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        IngressBackpressureGuard guard = new IngressBackpressureGuard(
                true, 50_000L, 2_000L, 1_000L, 10_000L,
                "invoice-events", "company-reward-deltas", "streams", "proj",
                null, null, metrics
        );

        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                100,
                metrics,
                PublishCircuitBreaker.noop(),
                InvoiceEventPublisher.AckMode.ASYNC,
                500L,
                guard,
                OutboxService.disabled()
        );

        // Downstream lag 120k (> 50k maxConsumerLag, ~12s queue age) -> sheds with OverloadException + Retry-After >= 2
        guard.evaluateLag(120_000L, 10_000L, 1_000_000_000L);
        OverloadException ex = assertThrows(OverloadException.class,
                () -> publisher.publish(new InvoiceSimulationRequest("INV-SHED", "CO-1")));
        assertTrue(ex.retryAfterSeconds() >= 2);
        assertEquals(1.0, registry.counter("gamification.invoice.rejected.lag").count());

        // Drain lag back below threshold -> admission resumes
        guard.evaluateLag(5_000L, 100_000L, 1_000_000_000L);
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-OK"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        assertEquals("PUBLISHING", publisher.publish(new InvoiceSimulationRequest("INV-OK", "CO-1")).status());
    }

    @Test
    void outboxPersistsWalDurablyAndTracksDeliveryLifecycleAndCancellation(@TempDir Path tempDir) {
        Path journal = tempDir.resolve("outbox/outbox.wal");
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        OutboxService outbox = new OutboxService(true, journal.toString(), kafkaTemplate, "invoice-events", metrics, 60_000L);
        try {
            when(kafkaTemplate.send(eq("invoice-events"), eq("INV-OUT-1"), any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            when(kafkaTemplate.send(eq("invoice-events"), eq("INV-CANCEL-1"), any()))
                    .thenReturn(CompletableFuture.completedFuture(null));

            InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                    kafkaTemplate,
                    "invoice-events",
                    100,
                    metrics,
                    PublishCircuitBreaker.noop(),
                    InvoiceEventPublisher.AckMode.ASYNC,
                    500L,
                    IngressBackpressureGuard.noop(),
                    outbox
            );

            InvoiceAcceptedResponse resp = publisher.publish(new InvoiceSimulationRequest("INV-OUT-1", "CO-OUT"));
            assertEquals("DURABLE", resp.status());
            assertEquals(InvoiceDeliveryStatus.DURABLE, outbox.findLatestByInvoice("INV-OUT-1").orElseThrow().status());

            InvoiceAcceptedResponse cancelResp = publisher.publishCancellation(
                    new InvoiceCancellationRequest("INV-CANCEL-1", "CO-OUT", "cancelled by issuer"));
            assertEquals("DURABLE", cancelResp.status());
            assertEquals(InvoiceDeliveryStatus.DURABLE,
                    outbox.findLatestByInvoice("CANCEL:INV-CANCEL-1").orElseThrow().status());

            // Reopen WAL journal to verify durability across restart
            OutboxService reopened = new OutboxService(true, journal.toString(), kafkaTemplate, "invoice-events", metrics, 60_000L);
            try {
                assertEquals(InvoiceDeliveryStatus.DURABLE, reopened.findLatestByInvoice("INV-OUT-1").orElseThrow().status());
            } finally {
                reopened.shutdown();
            }
        } finally {
            outbox.shutdown();
        }
    }
}
