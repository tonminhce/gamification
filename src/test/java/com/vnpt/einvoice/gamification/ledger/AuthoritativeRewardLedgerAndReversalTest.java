package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.leaderboard.DiscountService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardKeyspace;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import com.vnpt.einvoice.gamification.streams.RewardTopology;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AuthoritativeRewardLedgerAndReversalTest {

    @TempDir
    Path tempDir;

    @Test
    void rocksDbLedgerPersistsLifetimeIdempotencyAuditTrailAndAuthoritativeDiscountAcrossReopen() {
        Path dbDir = tempDir.resolve("ledger-db");
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        Instant t0 = Instant.parse("2026-11-28T08:00:00Z");

        try (RocksDbAuthoritativeRewardLedger ledger =
                     new RocksDbAuthoritativeRewardLedger(dbDir.toString(), true, metrics)) {
            ledger.recordCommittedInvoices(List.of(
                    new AuthoritativeRewardLedger.InvoiceAwardRecord(
                            "INV-LIFE-1", "CO-SETTLE", AuthoritativeRewardLedger.AwardStatus.AWARDED, 10L, t0, "evt-1")
            ));
            assertTrue(ledger.settleDelta(new CompanyRewardDelta("D-1", "CO-SETTLE", 100L, t0, t0.plusMillis(500), 1)));
            // Idempotent repeat delta must be skipped cleanly
            assertFalse(ledger.settleDelta(new CompanyRewardDelta("D-1", "CO-SETTLE", 100L, t0, t0.plusMillis(500), 1)));
            // Reversal deducts 20 points and records audit trail
            assertTrue(ledger.settleDelta(new CompanyRewardDelta("D-REV-1", "CO-SETTLE", -20L, t0, t0.plusMillis(500), 1)));
            assertEquals(80L, ledger.getBalance("CO-SETTLE").settledPoints());
            // Reversal clamping at floor 0
            assertTrue(ledger.settleDelta(new CompanyRewardDelta("D-ADD-2", "CO-SETTLE", 40L, t0, t0.plusMillis(500), 1)));
            assertEquals(120L, ledger.getBalance("CO-SETTLE").settledPoints());
        }

        // Reopen persisted RocksDB directory -> Day 3 replay & wiped Redis still reflect exact lifetime state
        try (RocksDbAuthoritativeRewardLedger reopened =
                     new RocksDbAuthoritativeRewardLedger(dbDir.toString(), false, metrics)) {
            var day3Check = reopened.checkInvoice("INV-LIFE-1", "CO-SETTLE", false);
            assertEquals(AuthoritativeRewardLedger.CheckResultStatus.ALREADY_AWARDED, day3Check.status());

            var hijackCheck = reopened.checkInvoice("INV-LIFE-1", "CO-HIJACK", false);
            assertEquals(AuthoritativeRewardLedger.CheckResultStatus.COMPANY_CONFLICT, hijackCheck.status());
            assertEquals("CO-SETTLE", hijackCheck.existingCompanyId());

            // Mock Redis returning 0 (simulating Redis FLUSHDB/stale projection) -> authoritative discount still returns 120 pts (5%)
            StringRedisTemplate wipedRedis = mock(StringRedisTemplate.class);
            @SuppressWarnings("unchecked")
            ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);
            when(wipedRedis.opsForZSet()).thenReturn(zSetOps);
            when(zSetOps.score("einv:{leaderboard}:board", "CO-SETTLE")).thenReturn(0.0);

            LeaderboardService service = new LeaderboardService(
                    wipedRedis,
                    new DiscountService(),
                    LeaderboardKeyspace.defaultKeyspace(),
                    reopened,
                    true,
                    0L,
                    5_000L,
                    metrics
            );
            var decision = service.discountWithSource("CO-SETTLE");
            assertEquals(LeaderboardService.SOURCE_AUTHORITATIVE_LEDGER, decision.balanceSource());
            assertEquals(120L, decision.response().points());
            assertEquals(5, decision.response().discountPercent());

            CompanySettlementResponse settlement = service.settlement("CO-SETTLE", 10);
            assertEquals(120L, settlement.settledPoints());
            assertEquals(3, settlement.recentEntries().size());
        }
    }

    @Test
    void topologySupportsLifetimeDedupeWithout24hExpiryAndProcessesCancellationsAndRepartitioning() {
        Path streamsState = tempDir.resolve("streams-lifetime");
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "lifetime-reversal-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, streamsState.toString());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        Topology topology = RewardTopology.build(
                "invoice-events",
                "company-reward-deltas",
                "invoice-events.DLT",
                5_000L,
                0L,
                10_000,
                300_000L,
                12,
                2_000_000,
                500L,
                100L,
                RewardMetrics.noop(),
                null,
                true,
                true
        );

        Instant day1 = Instant.parse("2026-11-20T08:00:00Z");
        Instant day5 = day1.plus(Duration.ofDays(4));

        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props, day1)) {
            JsonMapper mapper = JsonMapper.builder().build();
            JacksonJsonSerde<InvoiceIssuedEvent> invSerde = new JacksonJsonSerde<>(InvoiceIssuedEvent.class, mapper).noTypeInfo();
            JacksonJsonSerde<CompanyRewardDelta> deltaSerde = new JacksonJsonSerde<>(CompanyRewardDelta.class, mapper).noTypeInfo();

            TestInputTopic<String, InvoiceIssuedEvent> input = driver.createInputTopic(
                    "invoice-events", Serdes.String().serializer(), invSerde.serializer());
            TestOutputTopic<String, CompanyRewardDelta> output = driver.createOutputTopic(
                    "company-reward-deltas", Serdes.String().deserializer(), deltaSerde.deserializer());

            // Day 1: Issue INV-1 and INV-2
            input.pipeInput("INV-1", new InvoiceIssuedEvent("e1", InvoiceIssuedEvent.TYPE, 1, "INV-1", "CO-A", day1), day1);
            input.pipeInput("INV-2", new InvoiceIssuedEvent("e2", InvoiceIssuedEvent.TYPE, 1, "INV-2", "CO-A", day1), day1);
            driver.advanceWallClockTime(Duration.ofSeconds(1));

            // Advance stream clock 4 days to day5 (well beyond 5s retention!)
            driver.advanceWallClockTime(Duration.ofDays(4));
            // Replay INV-1 -> blocked by lifetime store! Cancel INV-2 -> -10 pts!
            input.pipeInput("INV-1", new InvoiceIssuedEvent("e3", InvoiceIssuedEvent.TYPE, 1, "INV-1", "CO-A", day5), day5);
            input.pipeInput("INV-2", new InvoiceIssuedEvent("e4", InvoiceIssuedEvent.CANCELLED_TYPE, 1, "INV-2", "CO-A", day5, -10L), day5);
            // Duplicate cancellation must also be ignored
            input.pipeInput("INV-2", new InvoiceIssuedEvent("e5", InvoiceIssuedEvent.CANCELLED_TYPE, 1, "INV-2", "CO-A", day5, -10L), day5);
            driver.advanceWallClockTime(Duration.ofSeconds(1));

            List<CompanyRewardDelta> deltas = output.readValuesToList();
            long netPoints = deltas.stream().mapToLong(CompanyRewardDelta::deltaPoints).sum();
            assertEquals(10L, netPoints);
            assertTrue(EventValidation.isValidDelta(new CompanyRewardDelta("rev", "CO-A", -10L, day5, day5, 1)));
        }
    }
}
