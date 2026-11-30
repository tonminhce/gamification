package com.vnpt.einvoice.gamification.invoice;

import com.vnpt.einvoice.gamification.api.InvoiceAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceBatchAcceptedResponse;
import com.vnpt.einvoice.gamification.api.InvoiceSimulationRequest;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.exception.EventPublishException;
import com.vnpt.einvoice.gamification.exception.OverloadException;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PublishCircuitBreakerTest {

    @Mock
    KafkaTemplate<String, InvoiceIssuedEvent> kafkaTemplate;

    @Test
    void tripsOpenAfterConsecutiveFailuresAndClosesAfterHalfOpenProbes() throws Exception {
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 3, 120L, 2);
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());
        assertTrue(breaker.allowRequest());

        breaker.recordFailure();
        breaker.recordFailure();
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());

        breaker.recordFailure();
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());
        assertFalse(breaker.allowRequest());

        Thread.sleep(150L);
        assertTrue(breaker.allowRequest());
        assertEquals(PublishCircuitBreaker.State.HALF_OPEN, breaker.currentState());
        assertTrue(breaker.allowRequest());
        assertFalse(breaker.allowRequest());

        breaker.recordSuccess();
        assertEquals(PublishCircuitBreaker.State.HALF_OPEN, breaker.currentState());
        breaker.recordSuccess();
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());
    }

    @Test
    void halfOpenFailureImmediatelyReopensCircuit() throws Exception {
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 1, 100L, 2);
        breaker.recordFailure();
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());

        Thread.sleep(120L);
        assertTrue(breaker.allowRequest());
        assertEquals(PublishCircuitBreaker.State.HALF_OPEN, breaker.currentState());

        breaker.recordFailure();
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());
    }

    @Test
    void brokerAckModeWaitsForKafkaDurabilityAndShedsWhenCircuitOpens() {
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 2, 5_000L, 1);
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                10,
                new RewardMetrics(registry),
                breaker,
                InvoiceEventPublisher.AckMode.BROKER_ACK,
                500L
        );

        InvoiceAcceptedResponse single = publisher.publish(new InvoiceSimulationRequest("INV-1", "CO-1"));
        assertEquals("DURABLE", single.status());

        InvoiceBatchAcceptedResponse batch = publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-2", "CO-1"),
                new InvoiceSimulationRequest("INV-3", "CO-2")
        ));
        assertEquals("DURABLE", batch.status());
        assertEquals(2, batch.acceptedCount());
    }

    @Test
    void openCircuitRejectsPublishWithoutCallingKafkaOrLeakingPermits() {
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> failed1 =
                CompletableFuture.failedFuture(new RuntimeException("broker down 1"));
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> failed2 =
                CompletableFuture.failedFuture(new RuntimeException("broker down 2"));
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(failed1)
                .thenReturn(failed2);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 2, 5_000L, 1);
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
                () -> publisher.publish(new InvoiceSimulationRequest("INV-1", "CO-1")));
        assertThrows(EventPublishException.class,
                () -> publisher.publish(new InvoiceSimulationRequest("INV-2", "CO-1")));

        assertEquals(PublishCircuitBreaker.State.OPEN, publisher.circuitBreakerState());
        assertThrows(OverloadException.class,
                () -> publisher.publish(new InvoiceSimulationRequest("INV-3", "CO-1")));
        assertEquals(1.0, registry.counter("gamification.ingest.circuit.rejected").count());

        assertThrows(OverloadException.class,
                () -> publisher.publishBatch(List.of(new InvoiceSimulationRequest("INV-4", "CO-1"))));
        verifyNoMoreInteractions(kafkaTemplate);
    }

    @Test
    void epochIsolationPreventsStaleCompletionsFromCorruptingNewWindow() throws Exception {
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 2, 80L, 1);

        PublishCircuitBreaker.Permit staleClosedPermit = breaker.acquirePermission();
        assertTrue(staleClosedPermit.allowed());
        assertEquals(0L, staleClosedPermit.epoch());

        breaker.recordFailure();
        breaker.recordFailure();
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());

        Thread.sleep(100L);
        PublishCircuitBreaker.Permit halfOpenProbe = breaker.acquirePermission();
        assertTrue(halfOpenProbe.allowed());
        assertEquals(PublishCircuitBreaker.State.HALF_OPEN, breaker.currentState());

        // Stale failure from epoch 0 must NOT trip the active HALF_OPEN window (epoch 2)
        breaker.recordFailure(staleClosedPermit.epoch());
        assertEquals(PublishCircuitBreaker.State.HALF_OPEN, breaker.currentState());

        breaker.recordSuccess(halfOpenProbe.epoch());
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());

        // Stale failure from epoch 2 must NOT affect the newly closed epoch 3 window
        breaker.recordFailure(halfOpenProbe.epoch());
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());
    }

    @Test
    void slidingWindowTripsOnSustainedFailureRateEvenWithInterleavedSuccesses() {
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 4, 5_000L, 1, 8, 50);

        // 8 successes followed by 1 failure -> 1/8 = 12.5% -> stays CLOSED
        for (int i = 0; i < 8; i++) {
            breaker.recordSuccess();
        }
        breaker.recordFailure();
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());

        // Interleaved S, F, S, F, F, F pushes failures to 4/8 (50%) -> trips OPEN despite interleaved successes
        breaker.recordSuccess();
        breaker.recordFailure();
        breaker.recordSuccess();
        breaker.recordFailure();
        breaker.recordFailure();
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());
    }

    @Test
    void halfOpenDoesNotLeakProbeSlotsWhenSemaphoreSaturated() throws Exception {
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> pendingInFlight = new CompletableFuture<>();
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> failTrip =
                CompletableFuture.failedFuture(new RuntimeException("broker fail"));
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(pendingInFlight)
                .thenReturn(failTrip)
                .thenReturn(CompletableFuture.completedFuture(null));

        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 1, 80L, 1);
        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                2,
                RewardMetrics.noop(),
                breaker,
                InvoiceEventPublisher.AckMode.ASYNC,
                500L
        );

        // Holds 1 of 2 semaphore permits while request 2 trips circuit OPEN
        publisher.publish(new InvoiceSimulationRequest("INV-HOLD", "CO-1"));
        publisher.publish(new InvoiceSimulationRequest("INV-TRIP", "CO-1"));
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());

        // After cooldown, batch of 2 fails semaphore check BEFORE consuming the single HALF_OPEN probe slot
        Thread.sleep(100L);
        assertThrows(OverloadException.class, () -> publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-OV-1", "CO-1"),
                new InvoiceSimulationRequest("INV-OV-2", "CO-1")
        )));
        assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());

        // Release in-flight permit and confirm HALF_OPEN probe executes and closes cleanly
        pendingInFlight.complete(null);
        InvoiceAcceptedResponse probe = publisher.publish(new InvoiceSimulationRequest("INV-PROBE", "CO-1"));
        assertEquals("PUBLISHING", probe.status());
        assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());
    }

    @Test
    void brokerAckBatchFailsFastWithoutWaitingFullTimeoutOnPartialError() {
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> stalled = new CompletableFuture<>();
        CompletableFuture<SendResult<String, InvoiceIssuedEvent>> immediateFail =
                CompletableFuture.failedFuture(new RuntimeException("partition leader not available"));
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-1"), any())).thenReturn(stalled);
        when(kafkaTemplate.send(eq("invoice-events"), eq("INV-2"), any())).thenReturn(immediateFail);

        InvoiceEventPublisher publisher = new InvoiceEventPublisher(
                kafkaTemplate,
                "invoice-events",
                10,
                RewardMetrics.noop(),
                new PublishCircuitBreaker(true, 5, 5_000L, 1),
                InvoiceEventPublisher.AckMode.BROKER_ACK,
                30_000L
        );

        long startNanos = System.nanoTime();
        assertThrows(EventPublishException.class, () -> publisher.publishBatch(List.of(
                new InvoiceSimulationRequest("INV-1", "CO-1"),
                new InvoiceSimulationRequest("INV-2", "CO-2")
        )));
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
        assertTrue(elapsedMs < 1_000L, "Expected fast failure on partial error, took " + elapsedMs + "ms");

        stalled.complete(null);
    }

    @Test
    void concurrentEpochTransitionsPreserveNewWindowFailuresWithoutStaleResetRaces() throws Exception {
        PublishCircuitBreaker breaker = new PublishCircuitBreaker(true, 4, 50L, 2, 8, 50);
        int workers = 8;
        int rounds = 4;

        try (var pool = Executors.newFixedThreadPool(workers)) {
            for (int r = 0; r < rounds; r++) {
                // Force breaker OPEN via current CLOSED epoch
                for (int i = 0; i < 4; i++) {
                    PublishCircuitBreaker.Permit p = breaker.acquirePermission();
                    if (p.allowed()) {
                        breaker.recordFailure(p.epoch());
                    }
                }
                assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState());
                Thread.sleep(65L);

                // Race concurrent threads acquiring HALF_OPEN probes and recording successes/stale failures
                CountDownLatch startLatch = new CountDownLatch(1);
                List<Future<?>> futures = new ArrayList<>();
                AtomicInteger probeSuccesses = new AtomicInteger();
                long openEpoch = breaker.snapshot().epoch();
                for (int w = 0; w < workers; w++) {
                    final int idx = w;
                    futures.add(pool.submit(() -> {
                        startLatch.await();
                        // Deliberately inject stale failures from old epoch alongside real probe completions
                        breaker.recordFailure(openEpoch);
                        PublishCircuitBreaker.Permit permit = breaker.acquirePermission();
                        if (permit.allowed()) {
                            breaker.recordSuccess(permit.epoch());
                            probeSuccesses.incrementAndGet();
                        } else if (idx % 2 == 0) {
                            breaker.recordFailure(openEpoch);
                        }
                        return null;
                    }));
                }
                startLatch.countDown();
                for (Future<?> f : futures) {
                    f.get();
                }

                // After >=2 half-open probe successes, circuit must transition cleanly to CLOSED
                assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());
                assertTrue(probeSuccesses.get() >= 2);

                // Immediately record 4 fresh failures in the new CLOSED epoch — zero stale reset may erase them!
                long closedEpoch = breaker.snapshot().epoch();
                for (int i = 0; i < 4; i++) {
                    breaker.recordFailure(closedEpoch);
                }
                assertEquals(PublishCircuitBreaker.State.OPEN, breaker.currentState(),
                        "Round " + r + " failed to trip OPEN on 4 fresh failures in new CLOSED epoch");

                // Recover back to CLOSED for next round
                Thread.sleep(65L);
                for (int i = 0; i < 2; i++) {
                    PublishCircuitBreaker.Permit probe = breaker.acquirePermission();
                    assertTrue(probe.allowed());
                    breaker.recordSuccess(probe.epoch());
                }
                assertEquals(PublishCircuitBreaker.State.CLOSED, breaker.currentState());
            }
        }
    }
}
