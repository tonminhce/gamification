package com.vnpt.einvoice.gamification.ledger;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import com.vnpt.einvoice.gamification.streams.RewardTopology;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
class RedisLwtDedupeLedgerIntegrationTest {

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7.4-alpine")
            .withExposedPorts(6379);

    @TempDir
    Path stateDir;

    private LettuceConnectionFactory connectionFactory;
    private StringRedisTemplate redisTemplate;

    @BeforeEach
    void setUp() {
        connectionFactory = new LettuceConnectionFactory(
                redis.getHost(),
                redis.getMappedPort(6379)
        );
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushAll();
    }

    @AfterEach
    void tearDown() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    @Test
    void enforcesClaimedToEmittedStateMachineLeaseRecoveryAndConflictDetection() throws Exception {
        RedisLwtDedupeLedger ledger = new RedisLwtDedupeLedger(redisTemplate, 120L);
        Instant t0 = Instant.now();

        DedupeLedger.ClaimResult first = ledger.claim("INV-LWT-1", "COMPANY-A", "0:10", t0, Duration.ofMinutes(5));
        assertEquals(DedupeLedger.ClaimStatus.CLAIMED_NEW, first.status());
        assertTrue(first.shouldEmit());

        // Redelivery of exact same uncommitted offset recovers immediately before lease expires
        DedupeLedger.ClaimResult sameSourceRetry = ledger.claim("INV-LWT-1", "COMPANY-A", "0:10", t0, Duration.ofMinutes(5));
        assertEquals(DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, sameSourceRetry.status());

        // Different source before lease expiry sees IN_FLIGHT_CLAIMED_BY_OTHER
        DedupeLedger.ClaimResult concurrentOther = ledger.claim("INV-LWT-1", "COMPANY-A", "0:11", t0, Duration.ofMinutes(5));
        assertEquals(DedupeLedger.ClaimStatus.IN_FLIGHT_CLAIMED_BY_OTHER, concurrentOther.status());
        assertFalse(concurrentOther.shouldEmit());

        // After claim lease expiry, recovery from a new offset succeeds
        Thread.sleep(150L);
        DedupeLedger.ClaimResult expiredLeaseTakeover = ledger.claim("INV-LWT-1", "COMPANY-A", "0:11", Instant.now(), Duration.ofMinutes(5));
        assertEquals(DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, expiredLeaseTakeover.status());

        // Once EMITTED, replays are strictly duplicates and conflicting companyId is rejected
        ledger.markEmitted("INV-LWT-1", "0:11", Instant.now());
        assertEquals(
                DedupeLedger.ClaimStatus.DUPLICATE_EMITTED,
                ledger.claim("INV-LWT-1", "COMPANY-A", "0:12", Instant.now(), Duration.ofMinutes(5)).status()
        );
        DedupeLedger.ClaimResult conflict = ledger.claim("INV-LWT-1", "COMPANY-B", "0:13", Instant.now(), Duration.ofMinutes(5));
        assertEquals(DedupeLedger.ClaimStatus.CONFLICT, conflict.status());
        assertEquals("COMPANY-A", conflict.existingCompanyId());
    }

    @Test
    void topologyUsesExternalLedgerWithoutLocalDedupeRocksDbStore() {
        RedisLwtDedupeLedger ledger = new RedisLwtDedupeLedger(redisTemplate, 5_000L);
        Topology topology = RewardTopology.build(
                "invoice-events",
                "company-reward-deltas",
                "invoice-events.DLT",
                86_400_000L,
                10_000,
                500L,
                100L,
                RewardMetrics.noop(),
                ledger
        );

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "external-ledger-topology-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        Instant now = Instant.now();
        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props, now)) {
            assertNull(driver.getWindowStore("invoice-dedupe-store"));

            JsonMapper mapper = JsonMapper.builder().build();
            JacksonJsonSerde<InvoiceIssuedEvent> invoiceSerde = new JacksonJsonSerde<>(InvoiceIssuedEvent.class, mapper).noTypeInfo();
            JacksonJsonSerde<CompanyRewardDelta> deltaSerde = new JacksonJsonSerde<>(CompanyRewardDelta.class, mapper).noTypeInfo();

            TestInputTopic<String, InvoiceIssuedEvent> input = driver.createInputTopic(
                    "invoice-events", Serdes.String().serializer(), invoiceSerde.serializer());
            TestOutputTopic<String, CompanyRewardDelta> deltas = driver.createOutputTopic(
                    "company-reward-deltas", Serdes.String().deserializer(), deltaSerde.deserializer());
            TestOutputTopic<String, InvoiceIssuedEvent> dlt = driver.createOutputTopic(
                    "invoice-events.DLT", Serdes.String().deserializer(), invoiceSerde.deserializer());

            input.pipeInput("INV-EXT-1", new InvoiceIssuedEvent("e1", InvoiceIssuedEvent.TYPE, 1, "INV-EXT-1", "COMPANY-X", now), now);
            input.pipeInput("INV-EXT-1", new InvoiceIssuedEvent("e2", InvoiceIssuedEvent.TYPE, 1, "INV-EXT-1", "COMPANY-X", now), now);
            input.pipeInput("INV-EXT-1", new InvoiceIssuedEvent("e3", InvoiceIssuedEvent.TYPE, 1, "INV-EXT-1", "COMPANY-Z", now), now);

            driver.advanceWallClockTime(Duration.ofSeconds(1));

            List<CompanyRewardDelta> emitted = deltas.readValuesToList();
            assertEquals(1, emitted.size());
            assertEquals("COMPANY-X", emitted.getFirst().companyId());
            assertEquals(10L, emitted.getFirst().deltaPoints());

            List<InvoiceIssuedEvent> dltRecords = dlt.readValuesToList();
            assertEquals(1, dltRecords.size());
            assertEquals("COMPANY-Z", dltRecords.getFirst().companyId());
        }
    }

    @Test
    void claimBatchAndMarkEmittedBatchExecutePipelinedAcrossAllStatusesAndReloadAfterScriptFlush() throws Exception {
        RedisLwtDedupeLedger ledger = new RedisLwtDedupeLedger(redisTemplate, 5_000L);
        Instant now = Instant.now();

        // Seed 3 distinct invoice states prior to batch call:
        // 1) INV-B-EMITTED -> EMITTED for CO-1
        ledger.claim("INV-B-EMITTED", "CO-1", "0:1", now, Duration.ofMinutes(5));
        ledger.markEmitted("INV-B-EMITTED", "0:1", now);
        // 2) INV-B-RECOVER -> CLAIMED by 0:2 (same source recovers)
        ledger.claim("INV-B-RECOVER", "CO-2", "0:2", now, Duration.ofMinutes(5));
        // 3) INV-B-OTHER -> CLAIMED by 0:3 (different source sees IN_FLIGHT_CLAIMED_BY_OTHER)
        ledger.claim("INV-B-OTHER", "CO-3", "0:3", now, Duration.ofMinutes(5));

        // Flush Redis script cache to also exercise pipelined NOSCRIPT recovery
        redisTemplate.getConnectionFactory().getConnection().scriptingCommands().scriptFlush();

        List<DedupeLedger.ClaimResult> batchResults = ledger.claimBatch(
                List.of(
                        new DedupeLedger.ClaimRequest("INV-B-NEW", "CO-4", "0:4", now),
                        new DedupeLedger.ClaimRequest("INV-B-EMITTED", "CO-1", "0:5", now),
                        new DedupeLedger.ClaimRequest("INV-B-EMITTED", "CO-HIJACK", "0:6", now),
                        new DedupeLedger.ClaimRequest("INV-B-RECOVER", "CO-2", "0:2", now),
                        new DedupeLedger.ClaimRequest("INV-B-OTHER", "CO-3", "0:99", now)
                ),
                Duration.ofMinutes(5)
        );

        assertEquals(5, batchResults.size());
        assertEquals(DedupeLedger.ClaimStatus.CLAIMED_NEW, batchResults.get(0).status());
        assertEquals(DedupeLedger.ClaimStatus.DUPLICATE_EMITTED, batchResults.get(1).status());
        assertEquals(DedupeLedger.ClaimStatus.CONFLICT, batchResults.get(2).status());
        assertEquals("CO-1", batchResults.get(2).existingCompanyId());
        assertEquals(DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, batchResults.get(3).status());
        assertEquals(DedupeLedger.ClaimStatus.IN_FLIGHT_CLAIMED_BY_OTHER, batchResults.get(4).status());

        // Flush scripts again and call pipelined markEmittedBatch
        redisTemplate.getConnectionFactory().getConnection().scriptingCommands().scriptFlush();
        ledger.markEmittedBatch(
                List.of(
                        new DedupeLedger.EmitRequest("INV-B-NEW", "0:4"),
                        new DedupeLedger.EmitRequest("INV-B-RECOVER", "0:2")
                ),
                Instant.now()
        );

        assertEquals(
                DedupeLedger.ClaimStatus.DUPLICATE_EMITTED,
                ledger.claim("INV-B-NEW", "CO-4", "0:100", Instant.now(), Duration.ofMinutes(5)).status()
        );
        assertEquals(
                DedupeLedger.ClaimStatus.DUPLICATE_EMITTED,
                ledger.claim("INV-B-RECOVER", "CO-2", "0:101", Instant.now(), Duration.ofMinutes(5)).status()
        );
    }

    @Test
    void bindsDeltaIdAndPreservesStoredDeltaIdAcrossExpiredLeaseTakeoverAndTracksLostEmitLease() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        RedisLwtDedupeLedger ledger = new RedisLwtDedupeLedger(redisTemplate, 120L, metrics);
        Instant t0 = Instant.now();

        DedupeLedger.ClaimResult first = ledger.claim("INV-BIND-1", "CO-1", "0:10", t0, Duration.ofMinutes(5));
        assertEquals(DedupeLedger.ClaimStatus.CLAIMED_NEW, first.status());
        assertFalse(first.hasStoredDeltaId());

        String originalDeltaId = "ext:0:1000:CO-1:10:11";
        Map<String, DedupeLedger.BoundDelta> bound = ledger.bindDeltaBatchWithPoints(List.of(
                new DedupeLedger.BindDeltaRequest("INV-BIND-1", "0:10", originalDeltaId, 20L)
        ));
        assertEquals(originalDeltaId, bound.get("INV-BIND-1").deltaId());
        assertEquals(20L, bound.get("INV-BIND-1").deltaPoints());

        // Lease expires -> recovering worker claims from new source 0:11 and recovers the exact bound deltaId and deltaPoints
        Thread.sleep(150L);
        DedupeLedger.ClaimResult recovered = ledger.claim("INV-BIND-1", "CO-1", "0:11", Instant.now(), Duration.ofMinutes(5));
        assertEquals(DedupeLedger.ClaimStatus.RECOVERABLE_CLAIMED_UNEMITTED, recovered.status());
        assertEquals(originalDeltaId, recovered.storedDeltaId());
        assertEquals(20L, recovered.storedDeltaPoints());

        // Recovering caller calling BIND_DELTA with a different proposed ID and points preserves originalDeltaId and 20L
        Map<String, DedupeLedger.BoundDelta> boundAfter = ledger.bindDeltaBatchWithPoints(List.of(
                new DedupeLedger.BindDeltaRequest("INV-BIND-1", "0:11", "ext:0:1000:CO-1:11:11", 10L)
        ));
        assertEquals(originalDeltaId, boundAfter.get("INV-BIND-1").deltaId());
        assertEquals(20L, boundAfter.get("INV-BIND-1").deltaPoints());

        // Stale worker 0:10 attempts EMIT after 0:11 took over lease -> code 6 increments emit_lease_lost
        ledger.markEmitted("INV-BIND-1", "0:10", Instant.now());
        assertEquals(1.0, registry.counter("gamification.streams.dedupe.ledger.emit_lease_lost").count());

        // Vanished key before EMIT throws loudly
        assertThrows(IllegalStateException.class,
                () -> ledger.markEmitted("INV-NONEXISTENT", "0:99", Instant.now()));
        assertEquals(2.0, registry.counter("gamification.streams.dedupe.ledger.emit_lease_lost").count());
    }
}
