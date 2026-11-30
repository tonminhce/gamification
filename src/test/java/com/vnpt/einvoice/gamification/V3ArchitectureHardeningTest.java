package com.vnpt.einvoice.gamification;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.api.InvoiceDeliveryStatus;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.invoice.OutboxService;
import com.vnpt.einvoice.gamification.leaderboard.DiscountService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardKeyspace;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardReconciliationService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.ledger.AuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.ledger.DedupeLedger;
import com.vnpt.einvoice.gamification.ledger.ExternalLedgerBatchProcessor;
import com.vnpt.einvoice.gamification.ledger.JdbcAuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.ledger.RocksDbAuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import com.vnpt.einvoice.gamification.streams.RewardTopology;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class V3ArchitectureHardeningTest {

    @TempDir
    Path tempDir;

    @Test
    void sharedJdbcAuthoritativeLedgerEliminatesSplitPodDriftAndSupportsBatchSettlement() {
        String url = "jdbc:h2:mem:v3_shared_ledger_" + System.nanoTime()
                + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1";
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        Instant t0 = Instant.parse("2026-11-30T08:00:00Z");

        try (JdbcAuthoritativeRewardLedger projectorPod = new JdbcAuthoritativeRewardLedger(url, "sa", "", 4, metrics);
             JdbcAuthoritativeRewardLedger readApiPod = new JdbcAuthoritativeRewardLedger(url, "sa", "", 4, metrics)) {

            List<CompanyRewardDelta> batch = List.of(
                    new CompanyRewardDelta("D-BATCH-1", "CO-SHARED-1", 100L, t0, t0.plusMillis(500), 1),
                    new CompanyRewardDelta("D-BATCH-2", "CO-SHARED-1", 50L, t0, t0.plusMillis(500), 1),
                    new CompanyRewardDelta("D-BATCH-3", "CO-SHARED-2", 40L, t0, t0.plusMillis(500), 1),
                    // Duplicate inside same batch is idempotently dropped
                    new CompanyRewardDelta("D-BATCH-1", "CO-SHARED-1", 100L, t0, t0.plusMillis(500), 1)
            );
            assertEquals(3, projectorPod.settleDeltaBatch(batch));
            // Replay of already settled deltas returns 0 across pods
            assertEquals(0, readApiPod.settleDeltaBatch(batch));

            // Read API pod querying shared DB observes exact settled points immediately
            assertEquals(150L, readApiPod.getBalance("CO-SHARED-1").settledPoints());
            assertEquals(40L, readApiPod.getBalance("CO-SHARED-2").settledPoints());

            // Negative adjustment reversal
            assertEquals(1, projectorPod.settleDeltaBatch(List.of(
                    new CompanyRewardDelta("D-REV-1", "CO-SHARED-1", -25L, t0, t0.plusMillis(500), 1)
            )));
            assertEquals(125L, readApiPod.getBalance("CO-SHARED-1").settledPoints());
            List<CompanySettlementResponse.SettlementAuditEntry> audit = readApiPod.getRecentAuditEntries("CO-SHARED-1", 10);
            assertEquals(3, audit.size());
        }

        // Verify RocksDB single-WriteBatch settlement also deduplicates and commits batch atomically
        Path rocksDir = tempDir.resolve("rocks-batch");
        try (RocksDbAuthoritativeRewardLedger rocks = new RocksDbAuthoritativeRewardLedger(rocksDir.toString(), true, metrics)) {
            assertEquals(2, rocks.settleDeltaBatch(List.of(
                    new CompanyRewardDelta("R-1", "CO-R1", 30L, t0, t0.plusMillis(500), 1),
                    new CompanyRewardDelta("R-2", "CO-R1", 20L, t0, t0.plusMillis(500), 1),
                    new CompanyRewardDelta("R-1", "CO-R1", 30L, t0, t0.plusMillis(500), 1)
            )));
            assertEquals(50L, rocks.getBalance("CO-R1").settledPoints());
        }
    }

    @Test
    void invoiceLifecycleStateMachineFixesOutOfOrderCancellationAndAdjustmentReversal() {
        runLifecycleStateMachineVerification(false); // 24h WindowStore mode
        runLifecycleStateMachineVerification(true);  // Lifetime KeyValueStore mode
    }

    private void runLifecycleStateMachineVerification(boolean lifetimeMode) {
        Path stateDir = tempDir.resolve(lifetimeMode ? "streams-life-v3" : "streams-win-v3");
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "v3-lifecycle-" + lifetimeMode);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        Topology topology = RewardTopology.build(
                "invoice-events",
                "company-reward-deltas",
                "invoice-events.DLT",
                86_400_000L,
                0L,
                10_000,
                300_000L,
                12,
                2_000_000,
                500L,
                100L,
                RewardMetrics.noop(),
                null,
                lifetimeMode,
                true
        );

        Instant t0 = Instant.parse("2026-11-30T08:00:00Z");
        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props, t0)) {
            JsonMapper mapper = JsonMapper.builder().build();
            JacksonJsonSerde<InvoiceIssuedEvent> invSerde = new JacksonJsonSerde<>(InvoiceIssuedEvent.class, mapper).noTypeInfo();
            JacksonJsonSerde<CompanyRewardDelta> deltaSerde = new JacksonJsonSerde<>(CompanyRewardDelta.class, mapper).noTypeInfo();

            TestInputTopic<String, InvoiceIssuedEvent> input = driver.createInputTopic(
                    "invoice-events", Serdes.String().serializer(), invSerde.serializer());
            TestOutputTopic<String, CompanyRewardDelta> output = driver.createOutputTopic(
                    "company-reward-deltas", Serdes.String().deserializer(), deltaSerde.deserializer());

            // Case 1 (Finding V2-02 Scenario 5): CANCELLED arrives BEFORE ISSUED -> final balance MUST be 0 (not +10!)
            input.pipeInput("INV-OOO", new InvoiceIssuedEvent("e1", InvoiceIssuedEvent.CANCELLED_TYPE, 1, "INV-OOO", "CO-OOO", t0, -10L), t0);
            driver.advanceWallClockTime(Duration.ofSeconds(1));
            input.pipeInput("INV-OOO", new InvoiceIssuedEvent("e2", InvoiceIssuedEvent.TYPE, 1, "INV-OOO", "CO-OOO", t0.plusSeconds(2)), t0.plusSeconds(2));
            driver.advanceWallClockTime(Duration.ofSeconds(1));

            // Case 2 (Scenarios 6 & 7): ISSUED (+10) -> ADJUSTED (+5, tx="TX-ADJ-1") + retry with NEW eventId -> CANCELLED (-15 full net reversal!)
            input.pipeInput("INV-ADJ", new InvoiceIssuedEvent("e3", InvoiceIssuedEvent.TYPE, 1, "INV-ADJ", "CO-FULL", t0.plusSeconds(4), 10L, 1L, "ISSUE-1"), t0.plusSeconds(4));
            input.pipeInput("INV-ADJ", new InvoiceIssuedEvent("e4-try1", InvoiceIssuedEvent.ADJUSTED_TYPE, 1, "INV-ADJ", "CO-FULL", t0.plusSeconds(4), 5L, 2L, "TX-ADJ-1"), t0.plusSeconds(4));
            // Retry of same businessTransactionId with brand-new HTTP eventId AND stale version -> deduplicated cleanly!
            input.pipeInput("INV-ADJ", new InvoiceIssuedEvent("e4-try2", InvoiceIssuedEvent.ADJUSTED_TYPE, 1, "INV-ADJ", "CO-FULL", t0.plusSeconds(4), 5L, 2L, "TX-ADJ-1"), t0.plusSeconds(4));
            input.pipeInput("INV-ADJ", new InvoiceIssuedEvent("e4-stale", InvoiceIssuedEvent.ADJUSTED_TYPE, 1, "INV-ADJ", "CO-FULL", t0.plusSeconds(4), 99L, 1L, "TX-STALE"), t0.plusSeconds(4));
            driver.advanceWallClockTime(Duration.ofSeconds(1));

            // Cancel INV-ADJ in next window -> must emit -15 (reversing 10 + 5), leaving exact 0 net points!
            input.pipeInput("INV-ADJ", new InvoiceIssuedEvent("e5", InvoiceIssuedEvent.CANCELLED_TYPE, 1, "INV-ADJ", "CO-FULL", t0.plusSeconds(10), -10L, 3L, "TX-CANCEL"), t0.plusSeconds(10));
            driver.advanceWallClockTime(Duration.ofSeconds(1));

            List<CompanyRewardDelta> deltas = output.readValuesToList();
            long oooSum = deltas.stream().filter(d -> "CO-OOO".equals(d.companyId())).mapToLong(CompanyRewardDelta::deltaPoints).sum();
            long fullSum = deltas.stream().filter(d -> "CO-FULL".equals(d.companyId())).mapToLong(CompanyRewardDelta::deltaPoints).sum();

            assertEquals(0L, oooSum, "Out-of-order CANCELLED then ISSUED must leave 0 net points (mode lifetime=" + lifetimeMode + ")");
            assertEquals(0L, fullSum, "ISSUED(+10) + ADJUSTED(+5) + CANCELLED(-15) must net cleanly to 0 (mode lifetime=" + lifetimeMode + ")");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void externalLedgerRecoversAuthoritativeInvoiceRecordAfterMidEmissionCrashOnDuplicateEmitted() {
        DedupeLedger externalLedger = mock(DedupeLedger.class);
        KafkaTemplate<String, CompanyRewardDelta> deltaTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, InvoiceIssuedEvent> dltTemplate = mock(KafkaTemplate.class);
        Path rocksDir = tempDir.resolve("rocks-crash-repair");

        long ts = System.currentTimeMillis();
        String deltaId = "ext:0:" + ts + ":CO-CRASH:55:55";
        DedupeLedger.ManifestInvoiceEntry manifestEntry = new DedupeLedger.ManifestInvoiceEntry(
                "INV-CRASH-1",
                "CO-CRASH",
                false,
                10L,
                1L,
                List.of("ISSUE"),
                "evt-55",
                ts
        );
        DedupeLedger.DeltaManifest manifest = new DedupeLedger.DeltaManifest(
                deltaId, "CO-CRASH", 10L, ts, 1, List.of(manifestEntry));

        when(externalLedger.claimBatch(anyList(), any())).thenReturn(List.of(
                new DedupeLedger.ClaimResult(DedupeLedger.ClaimStatus.DUPLICATE_EMITTED, "CO-CRASH", deltaId, 0L)
        ));
        when(externalLedger.getManifests(anyCollection())).thenReturn(Map.of(deltaId, manifest));

        try (RocksDbAuthoritativeRewardLedger authLedger =
                     new RocksDbAuthoritativeRewardLedger(rocksDir.toString(), false, RewardMetrics.noop())) {
            ExternalLedgerBatchProcessor processor = new ExternalLedgerBatchProcessor(
                    externalLedger,
                    authLedger,
                    true,
                    deltaTemplate,
                    dltTemplate,
                    RewardMetrics.noop(),
                    "company-reward-deltas",
                    "invoice-events.DLT",
                    86_400_000L,
                    300_000L,
                    5_000L,
                    500L,
                    5_000L
            );

            // Simulate redelivery after crash where Redis already EMITTED the key, but authLedger never recorded INV-CRASH-1
            assertFalse(authLedger.findInvoiceAward("INV-CRASH-1").isPresent());
            processor.consume(List.of(new ConsumerRecord<>(
                    "invoice-events", 0, 55L, ts, TimestampType.CREATE_TIME, 0, 0,
                    "INV-CRASH-1",
                    new InvoiceIssuedEvent("evt-55", InvoiceIssuedEvent.TYPE, 1, "INV-CRASH-1", "CO-CRASH", Instant.ofEpochMilli(ts)),
                    new RecordHeaders(), java.util.Optional.empty()
            )));

            // DUPLICATE_EMITTED recovery repaired authLedger from immutable DeltaManifest!
            var recovered = authLedger.findInvoiceAward("INV-CRASH-1");
            assertTrue(recovered.isPresent(), "Authoritative invoice award must be recovered from manifest on DUPLICATE_EMITTED");
            assertEquals("CO-CRASH", recovered.get().companyId());
            assertEquals(10L, recovered.get().netPoints());

            // Also test background sweep recoverPendingAuthoritativeCommits for staged manifest
            DedupeLedger.DeltaManifest staged = new DedupeLedger.DeltaManifest(
                    "ext:0:" + ts + ":CO-CRASH:56:56",
                    "CO-CRASH",
                    10L,
                    ts,
                    1,
                    List.of(new DedupeLedger.ManifestInvoiceEntry("INV-STAGED-1", "CO-CRASH", false, 10L, 1L, List.of("ISSUE"), "evt-56", ts))
            );
            authLedger.stagePendingManifest(staged);
            when(externalLedger.claim(eq("INV-STAGED-1"), eq("CO-CRASH"), any(), any(), any()))
                    .thenReturn(new DedupeLedger.ClaimResult(DedupeLedger.ClaimStatus.DUPLICATE_EMITTED, "CO-CRASH", staged.deltaId(), 0L));

            assertEquals(1, processor.recoverPendingAuthoritativeCommits(10));
            assertTrue(authLedger.findInvoiceAward("INV-STAGED-1").isPresent());
            assertTrue(authLedger.findPendingManifests(10).isEmpty());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void outboxBoundsMemoryCompactsWalAndRelaysPendingConcurrently() throws Exception {
        Path wal = tempDir.resolve("outbox/test.wal");
        KafkaTemplate<String, InvoiceIssuedEvent> kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(eq("invoice-events"), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        OutboxService outbox = new OutboxService(
                true, wal.toString(), kafkaTemplate, "invoice-events",
                RewardMetrics.noop(), 60_000L, 100, 120L
        );

        Instant now = Instant.now();
        List<InvoiceIssuedEvent> pendingRetained = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            InvoiceIssuedEvent evt = new InvoiceIssuedEvent("e-" + i, InvoiceIssuedEvent.TYPE, 1, "INV-" + i, "CO-OUT", now);
            outbox.appendPending(evt);
            if (i < 190) {
                outbox.markStatus(evt, InvoiceDeliveryStatus.DURABLE, "acked");
            } else {
                pendingRetained.add(evt);
            }
        }

        // Bounded recent statuses never exceed maxStatusEntries (100), keeping all 10 pending intact
        assertTrue(outbox.trackedStatusCount() <= 100);
        assertEquals(10, outbox.pendingCount());

        // Trigger explicit compaction and verify file lines shrink while keeping all 10 pending entries
        outbox.compactJournal();
        List<String> compactedLines = Files.readAllLines(wal);
        assertTrue(compactedLines.size() <= 110, "Compacted WAL should discard old history");

        // Reopen OutboxService from WAL -> streams lazily and reloads all 10 pending records for concurrent relay
        OutboxService reopened = new OutboxService(
                true, wal.toString(), kafkaTemplate, "invoice-events",
                RewardMetrics.noop(), 60_000L, 100, 120L
        );
        assertEquals(10, reopened.pendingCount());
        for (InvoiceIssuedEvent pending : pendingRetained) {
            var found = reopened.findLatestByInvoice(pending.invoiceId());
            assertTrue(found.isPresent());
            assertEquals(InvoiceDeliveryStatus.PUBLISHING, found.get().status());
        }
        reopened.relayPending();
        assertEquals(0, reopened.pendingCount());
    }

    @Test
    @SuppressWarnings("unchecked")
    void reconcilerDetectsAndRepairsDriftBetweenAuthoritativeLedgerAndRedisProjection() {
        String url = "jdbc:h2:mem:v3_reconcile_" + System.nanoTime()
                + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH";
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        Instant now = Instant.now();

        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);
        when(redisTemplate.opsForZSet()).thenReturn(zSetOps);

        try (JdbcAuthoritativeRewardLedger ledger = new JdbcAuthoritativeRewardLedger(url, "sa", "", 4, metrics)) {
            ledger.settleDeltaBatch(List.of(
                    new CompanyRewardDelta("REC-1", "CO-DRIFT", 500L, now, now.plusMillis(100), 1),
                    new CompanyRewardDelta("REC-2", "CO-OK", 100L, now, now.plusMillis(100), 1)
            ));

            // Inject Redis drift: CO-DRIFT has 50 pts in Redis instead of 500 pts
            when(zSetOps.score("einv:{leaderboard}:board", "CO-DRIFT")).thenReturn(50.0);
            when(zSetOps.score("einv:{leaderboard}:board", "CO-OK")).thenReturn(100.0);

            LeaderboardService lbService = new LeaderboardService(
                    redisTemplate, new DiscountService(), LeaderboardKeyspace.defaultKeyspace(),
                    ledger, true, 50L, 5_000L, 10L, metrics
            );
            LeaderboardReconciliationService reconciler = new LeaderboardReconciliationService(
                    ledger, redisTemplate, LeaderboardKeyspace.defaultKeyspace(), lbService, metrics, false, true, 100
            );

            LeaderboardReconciliationService.ReconciliationReport dryRun = reconciler.reconcile(false);
            assertEquals(2, dryRun.checkedCompanies());
            assertEquals(1, dryRun.driftedCompanies());
            assertEquals(0, dryRun.repairedCompanies());
            assertEquals(450L, dryRun.totalAbsDriftPoints());

            LeaderboardReconciliationService.ReconciliationReport repaired = reconciler.reconcile(true);
            assertEquals(1, repaired.repairedCompanies());
            verify(zSetOps).add("einv:{leaderboard}:board", "CO-DRIFT", 500.0);
            assertEquals(2.0, registry.counter("gamification.reconciliation.runs").count());
            assertEquals(1.0, registry.counter("gamification.reconciliation.repaired.companies").count());
        }
    }
}
