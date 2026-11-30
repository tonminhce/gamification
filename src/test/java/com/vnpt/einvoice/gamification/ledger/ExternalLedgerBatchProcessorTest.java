package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExternalLedgerBatchProcessorTest {

    @Test
    @SuppressWarnings("unchecked")
    void deduplicatesIntraBatchDuplicatesAndRoutesIntraBatchConflictsToDlt() {
        DedupeLedger ledger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);

        long ts = System.currentTimeMillis();
        when(ledger.claimBatch(anyList(), any())).thenReturn(List.of(
                new DedupeLedger.ClaimResult(DedupeLedger.ClaimStatus.CLAIMED_NEW, "CO-A", "", 0L)
        ));
        when(ledger.bindDeltaBatchWithPoints(anyList())).thenAnswer(inv -> {
            List<DedupeLedger.BindDeltaRequest> reqs = inv.getArgument(0);
            DedupeLedger.BindDeltaRequest req = reqs.getFirst();
            return Map.of(req.invoiceId(), new DedupeLedger.BoundDelta(req.deltaId(), req.deltaPoints()));
        });
        when(deltaTemplate.send(eq("company-reward-deltas"), eq("CO-A"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(dltTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                ledger,
                deltaTemplate,
                dltTemplate,
                metrics,
                "company-reward-deltas",
                "invoice-events.DLT",
                86_400_000L,
                300_000L,
                5_000L,
                500L,
                5_000L
        );

        ConsumerRecord<String, InvoiceIssuedEvent> first = record("INV-1", "CO-A", 0, 10L, ts);
        ConsumerRecord<String, InvoiceIssuedEvent> intraDup = record("INV-1", "CO-A", 0, 11L, ts);
        ConsumerRecord<String, InvoiceIssuedEvent> intraConflict = record("INV-1", "CO-HIJACK", 0, 12L, ts);

        processor.consume(List.of(first, intraDup, intraConflict));

        // Only 1 claim sent to Redis for unique invoice INV-1
        ArgumentCaptor<List<DedupeLedger.ClaimRequest>> claimCaptor = ArgumentCaptor.forClass(List.class);
        verify(ledger, times(1)).claimBatch(claimCaptor.capture(), any());
        assertEquals(1, claimCaptor.getValue().size());

        // Binds delta BEFORE sending to Kafka, and emits AFTER ack
        InOrder order = inOrder(ledger, deltaTemplate);
        order.verify(ledger).bindDeltaBatchWithPoints(anyList());
        order.verify(deltaTemplate).send(eq("company-reward-deltas"), eq("CO-A"), any());
        order.verify(ledger).markEmittedBatch(anyList(), any());

        // Only 10 pts emitted, 1 intra-batch duplicate, 1 intra-batch conflict routed to DLT
        ArgumentCaptor<CompanyRewardDelta> deltaCaptor = ArgumentCaptor.forClass(CompanyRewardDelta.class);
        verify(deltaTemplate).send(eq("company-reward-deltas"), eq("CO-A"), deltaCaptor.capture());
        assertEquals(10L, deltaCaptor.getValue().deltaPoints());

        ArgumentCaptor<ProducerRecord<String, InvoiceIssuedEvent>> dltCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(dltTemplate).send(dltCaptor.capture());
        assertEquals("CO-HIJACK", dltCaptor.getValue().value().companyId());
        assertEquals("INVOICE_COMPANY_CONFLICT",
                new String(dltCaptor.getValue().headers().lastHeader("x-dlt-reason").value(), StandardCharsets.UTF_8));

        assertEquals(1.0, registry.counter("gamification.streams.dedupe.unique").count());
        assertEquals(1.0, registry.counter("gamification.streams.dedupe.duplicate").count());
        assertEquals(1.0, registry.counter("gamification.streams.dedupe.conflict").count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesPreboundStoredDeltaIdOnCrashRecoveryWithoutCoalescingNewOffsets() {
        DedupeLedger ledger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);
        RewardMetrics metrics = RewardMetrics.noop();

        long ts = 1_700_000_000_000L;
        // Simulate now within retention for event ts by setting retention very large
        long retentionMs = 10_000_000_000_000L;

        when(ledger.claimBatch(anyList(), any())).thenReturn(List.of(
                new DedupeLedger.ClaimResult(
                        DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED,
                        "CO-A",
                        "ext:0:1700000000000:CO-A:5:6",
                        20L
                ),
                new DedupeLedger.ClaimResult(
                        DedupeLedger.ClaimStatus.CLAIMED_NEW,
                        "CO-A",
                        "",
                        0L
                )
        ));
        when(ledger.bindDeltaBatchWithPoints(anyList())).thenAnswer(inv -> {
            List<DedupeLedger.BindDeltaRequest> reqs = inv.getArgument(0);
            assertEquals(1, reqs.size());
            assertEquals("INV-NEW", reqs.getFirst().invoiceId());
            return Map.of("INV-NEW", new DedupeLedger.BoundDelta(reqs.getFirst().deltaId(), reqs.getFirst().deltaPoints()));
        });
        when(deltaTemplate.send(eq("company-reward-deltas"), eq("CO-A"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                ledger,
                deltaTemplate,
                dltTemplate,
                metrics,
                "company-reward-deltas",
                "invoice-events.DLT",
                retentionMs,
                10_000_000_000_000L,
                5_000L,
                500L,
                5_000L
        );

        ConsumerRecord<String, InvoiceIssuedEvent> recovered = record("INV-REC", "CO-A", 0, 5L, ts);
        ConsumerRecord<String, InvoiceIssuedEvent> fresh = record("INV-NEW", "CO-A", 0, 7L, ts + 100L);

        processor.consume(List.of(recovered, fresh));

        ArgumentCaptor<CompanyRewardDelta> deltaCaptor = ArgumentCaptor.forClass(CompanyRewardDelta.class);
        verify(deltaTemplate, times(2)).send(eq("company-reward-deltas"), eq("CO-A"), deltaCaptor.capture());

        List<CompanyRewardDelta> sent = deltaCaptor.getAllValues();
        // Split-poll recovery of only offset 5 from a previously bound 20-point group preserves 20L points
        assertEquals("ext:0:1700000000000:CO-A:5:6", sent.get(0).deltaId());
        assertEquals(20L, sent.get(0).deltaPoints());
        assertEquals("ext:0:1700000000000:CO-A:7:7", sent.get(1).deltaId());
        assertEquals(10L, sent.get(1).deltaPoints());
    }

    @Test
    @SuppressWarnings("unchecked")
    void splitPollRecoveryEmitsExactBoundPointsForSingleAndMultiRecordGroups() {
        DedupeLedger ledger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);

        long ts = System.currentTimeMillis();
        String boundId = "ext:0:" + ts + ":CO-SPLIT:10:11";
        when(ledger.claimBatch(anyList(), any()))
                // Poll 1: only offset 10 arrives from the 20-point bound pair
                .thenReturn(List.of(new DedupeLedger.ClaimResult(
                        DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, "CO-SPLIT", boundId, 20L)))
                // Poll 2 (alternate scenario): both offsets 10 and 11 arrive together -> still 20L (never 40L!)
                .thenReturn(List.of(
                        new DedupeLedger.ClaimResult(
                                DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, "CO-SPLIT", boundId, 20L),
                        new DedupeLedger.ClaimResult(
                                DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, "CO-SPLIT", boundId, 20L)
                ));
        when(deltaTemplate.send(eq("company-reward-deltas"), eq("CO-SPLIT"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                ledger, deltaTemplate, dltTemplate, RewardMetrics.noop(),
                "company-reward-deltas", "invoice-events.DLT",
                86_400_000L, 300_000L, 5_000L, 500L, 5_000L
        );

        processor.consume(List.of(record("INV-10", "CO-SPLIT", 0, 10L, ts)));
        processor.consume(List.of(
                record("INV-10", "CO-SPLIT", 0, 10L, ts),
                record("INV-11", "CO-SPLIT", 0, 11L, ts)
        ));

        ArgumentCaptor<CompanyRewardDelta> deltaCaptor = ArgumentCaptor.forClass(CompanyRewardDelta.class);
        verify(deltaTemplate, times(2)).send(eq("company-reward-deltas"), eq("CO-SPLIT"), deltaCaptor.capture());
        assertEquals(boundId, deltaCaptor.getAllValues().get(0).deltaId());
        assertEquals(20L, deltaCaptor.getAllValues().get(0).deltaPoints());
        assertEquals(boundId, deltaCaptor.getAllValues().get(1).deltaId());
        assertEquals(20L, deltaCaptor.getAllValues().get(1).deltaPoints());
    }

    @Test
    @SuppressWarnings("unchecked")
    void redisLwtLedgerEmitRecordsLeaseLostMetricOnCode6AndThrowsOnVanishedCode0() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        RedisLwtDedupeLedger ledger = new RedisLwtDedupeLedger(redisTemplate, 5_000L, metrics);

        when(redisTemplate.execute(any(RedisCallback.class))).thenReturn("sha-1");
        // Code 6 = NOT_OWNED_OR_EXPIRED (lease stolen)
        when(redisTemplate.executePipelined(any(RedisCallback.class)))
                .thenReturn(List.<Object>of(List.of(6L, "CO-A")));

        ledger.markEmitted("INV-STOLEN", "0:1", Instant.now());
        assertEquals(1.0, registry.counter("gamification.streams.dedupe.ledger.emit_lease_lost").count());

        // Code 0 = MISSING (key vanished before EMIT) -> increments metric and throws loudly
        when(redisTemplate.executePipelined(any(RedisCallback.class)))
                .thenReturn(List.<Object>of(List.of(0L, "")));

        assertThrows(IllegalStateException.class,
                () -> ledger.markEmitted("INV-VANISHED", "0:2", Instant.now()));
        assertEquals(2.0, registry.counter("gamification.streams.dedupe.ledger.emit_lease_lost").count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void manifestDrivenSplitPollRecoveryReplaysExactOriginalBatchDeltaIdAndPoints() {
        DedupeLedger ledger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);

        long ts = System.currentTimeMillis();
        String manifestDeltaId = "ext:0:" + ts + ":CO-M:100:101";
        when(ledger.claimBatch(anyList(), any())).thenReturn(List.of(
                // Simulate INV-101 recovered after A=EMITTED, B=CLAIMED with deltaPoints=0 stored in hash (manifest holds 20L)
                new DedupeLedger.ClaimResult(DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, "CO-M", manifestDeltaId, 0L)
        ));
        when(ledger.getManifests(anyCollection())).thenReturn(Map.of(
                manifestDeltaId, new DedupeLedger.DeltaManifest(manifestDeltaId, "CO-M", 20L, ts, 2)
        ));
        when(deltaTemplate.send(eq("company-reward-deltas"), eq("CO-M"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                ledger, deltaTemplate, dltTemplate, RewardMetrics.noop(),
                "company-reward-deltas", "invoice-events.DLT",
                86_400_000L, 300_000L, 5_000L, 500L, 5_000L
        );

        processor.consume(List.of(record("INV-101", "CO-M", 0, 101L, ts)));

        ArgumentCaptor<CompanyRewardDelta> deltaCaptor = ArgumentCaptor.forClass(CompanyRewardDelta.class);
        verify(deltaTemplate).send(eq("company-reward-deltas"), eq("CO-M"), deltaCaptor.capture());
        assertEquals(manifestDeltaId, deltaCaptor.getValue().deltaId());
        assertEquals(20L, deltaCaptor.getValue().deltaPoints());
        verify(ledger, never()).rebindUnmanifestedBatch(anyList());
    }

    @Test
    @SuppressWarnings("unchecked")
    void missingManifestForZeroPointPreboundClaimSafelyRebindsIntoNewManifest() {
        DedupeLedger ledger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);

        long ts = System.currentTimeMillis();
        String oldCrashedDeltaId = "ext:0:" + ts + ":CO-RB:10:11";
        when(ledger.claimBatch(anyList(), any())).thenReturn(List.of(
                new DedupeLedger.ClaimResult(DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, "CO-RB", oldCrashedDeltaId, 0L)
        ));
        // Empty manifests proves worker crashed BEFORE writing manifest and BEFORE sending to Kafka
        when(ledger.getManifests(anyCollection())).thenReturn(Map.of());
        when(ledger.rebindUnmanifestedBatch(anyList())).thenAnswer(inv -> {
            List<DedupeLedger.RebindDeltaRequest> reqs = inv.getArgument(0);
            var req = reqs.getFirst();
            return Map.of(req.invoiceId(), new DedupeLedger.BoundDelta(req.newDeltaId(), 0L));
        });
        when(deltaTemplate.send(eq("company-reward-deltas"), eq("CO-RB"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                ledger, deltaTemplate, dltTemplate, RewardMetrics.noop(),
                "company-reward-deltas", "invoice-events.DLT",
                86_400_000L, 300_000L, 5_000L, 500L, 5_000L
        );

        processor.consume(List.of(record("INV-RB", "CO-RB", 0, 11L, ts)));

        verify(ledger).rebindUnmanifestedBatch(anyList());
        verify(ledger).putManifests(anyCollection(), any());
        ArgumentCaptor<CompanyRewardDelta> deltaCaptor = ArgumentCaptor.forClass(CompanyRewardDelta.class);
        verify(deltaTemplate).send(eq("company-reward-deltas"), eq("CO-RB"), deltaCaptor.capture());
        assertEquals(10L, deltaCaptor.getValue().deltaPoints());
    }

    @Test
    @SuppressWarnings("unchecked")
    void concurrentBindMismatchAbortsBeforeManifestOrKafkaSend() {
        DedupeLedger ledger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);

        long ts = System.currentTimeMillis();
        when(ledger.claimBatch(anyList(), any())).thenReturn(List.of(
                new DedupeLedger.ClaimResult(DedupeLedger.ClaimStatus.CLAIMED_NEW, "CO-RACE", "", 0L)
        ));
        when(ledger.bindDeltaBatchWithPoints(anyList()))
                .thenReturn(Map.of("INV-RACE", new DedupeLedger.BoundDelta("other-worker-delta", 0L)));

        ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                ledger, deltaTemplate, dltTemplate, RewardMetrics.noop(),
                "company-reward-deltas", "invoice-events.DLT",
                86_400_000L, 300_000L, 5_000L, 500L, 5_000L
        );

        assertThrows(IllegalStateException.class,
                () -> processor.consume(List.of(record("INV-RACE", "CO-RACE", 0, 1L, ts))));
        verify(ledger, never()).putManifests(anyCollection(), any());
        verify(deltaTemplate, never()).send(any(), any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void cancellationUsesSeparateDedupeKeyAndEmitsNegativeDelta() {
        DedupeLedger ledger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);

        long ts = System.currentTimeMillis();
        when(ledger.claimBatch(anyList(), any())).thenReturn(List.of(
                new DedupeLedger.ClaimResult(DedupeLedger.ClaimStatus.CLAIMED_NEW, "CO-REV", "", 0L)
        ));
        when(ledger.bindDeltaBatchWithPoints(anyList())).thenAnswer(inv -> {
            List<DedupeLedger.BindDeltaRequest> reqs = inv.getArgument(0);
            var req = reqs.getFirst();
            return Map.of(req.invoiceId(), new DedupeLedger.BoundDelta(req.deltaId(), 0L));
        });
        when(deltaTemplate.send(eq("company-reward-deltas"), eq("CO-REV"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                ledger, deltaTemplate, dltTemplate, RewardMetrics.noop(),
                "company-reward-deltas", "invoice-events.DLT",
                86_400_000L, 300_000L, 5_000L, 500L, 5_000L
        );

        ConsumerRecord<String, InvoiceIssuedEvent> cancelRec = new ConsumerRecord<>(
                "invoice-events", 0, 50L, ts, TimestampType.CREATE_TIME, 0, 0,
                "INV-REV-1",
                new InvoiceIssuedEvent("evt-cancel", InvoiceIssuedEvent.CANCELLED_TYPE, 1, "INV-REV-1", "CO-REV", Instant.ofEpochMilli(ts), -10L),
                new org.apache.kafka.common.header.internals.RecordHeaders(),
                java.util.Optional.empty()
        );
        processor.consume(List.of(cancelRec));

        ArgumentCaptor<List<DedupeLedger.ClaimRequest>> claimCaptor = ArgumentCaptor.forClass(List.class);
        verify(ledger).claimBatch(claimCaptor.capture(), any());
        assertEquals("CANCEL:INV-REV-1", claimCaptor.getValue().getFirst().invoiceId());

        ArgumentCaptor<CompanyRewardDelta> deltaCaptor = ArgumentCaptor.forClass(CompanyRewardDelta.class);
        verify(deltaTemplate).send(eq("company-reward-deltas"), eq("CO-REV"), deltaCaptor.capture());
        assertEquals(-10L, deltaCaptor.getValue().deltaPoints());
    }

    private static ConsumerRecord<String, InvoiceIssuedEvent> record(
            String invoiceId,
            String companyId,
            int partition,
            long offset,
            long ts
    ) {
        return new ConsumerRecord<>(
                "invoice-events",
                partition,
                offset,
                ts,
                TimestampType.CREATE_TIME,
                0,
                0,
                invoiceId,
                new InvoiceIssuedEvent(
                        "evt-" + offset,
                        InvoiceIssuedEvent.TYPE,
                        InvoiceIssuedEvent.SCHEMA_VERSION,
                        invoiceId,
                        companyId,
                        Instant.ofEpochMilli(ts)
                ),
                new org.apache.kafka.common.header.internals.RecordHeaders(),
                java.util.Optional.empty()
        );
    }
}
