package com.vnpt.einvoice.gamification;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.leaderboard.DiscountService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardApplyService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardKeyspace;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardProjector;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardReconciliationService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.ledger.JdbcAuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import com.vnpt.einvoice.gamification.snapshot.LeaderboardSnapshot;
import com.vnpt.einvoice.gamification.snapshot.LeaderboardSnapshotService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end distributed integration test backed by real PostgreSQL 16, Kafka 4.4.0, and Redis 7.4:
 * <ul>
 *     <li>V2-01 & V2-07: Independent Projector vs Read API pods sharing PostgreSQL {@link JdbcAuthoritativeRewardLedger}
 *         with single-transaction batched delta settlements and zero discount drift after Redis wipe.</li>
 *     <li>V2-04: 16-shard atomic global {@code active-gen} cutover + instant rollback under concurrent readers
 *         guaranteeing zero mixed-generation shard reads.</li>
 *     <li>V2-05: Per-(shard, partition) checkpoint vector preserving skewed shard watermarks without double-counting.</li>
 *     <li>Backlog 9: Reconciliation service detecting & repairing Redis projection drift from PostgreSQL truth.</li>
 * </ul>
 */
@Testcontainers
class V3DistributedPostgresAndMultiShardIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7.4-alpine")
            .withExposedPorts(6379);

    @Container
    @SuppressWarnings("resource")
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("gamification")
            .withUsername("gamification")
            .withPassword("gamification-test");

    @TempDir
    Path snapshotDir;

    @Test
    void verifiesSharedPostgresAcrossSplitPodsAtomic16ShardCutoverSkewedCheckpointsAndReconciliation() throws Exception {
        String deltaTopic = "v3-deltas-" + System.nanoTime();
        createTopic(deltaTopic, 1);

        LettuceConnectionFactory redisFactory = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        redisFactory.afterPropertiesSet();
        StringRedisTemplate redisTemplate = new StringRedisTemplate(redisFactory);
        redisTemplate.afterPropertiesSet();

        LeaderboardKeyspace keyspace16 = new LeaderboardKeyspace("einv:{v3board}", "", "", 16);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);

        try (JdbcAuthoritativeRewardLedger projectorPostgres = new JdbcAuthoritativeRewardLedger(
                     postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), 8, metrics);
             JdbcAuthoritativeRewardLedger readApiPostgres = new JdbcAuthoritativeRewardLedger(
                     postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), 8, metrics)) {

            LeaderboardApplyService applyService = new LeaderboardApplyService(
                    redisTemplate, keyspace16, 86_400L, 500, metrics);

            // Simulate split Kubernetes pods: Projector Pod vs Read API Pod sharing PostgreSQL 16 + Redis
            LeaderboardProjector projectorPod = new LeaderboardProjector(
                    applyService, null, deltaTopic + ".DLT", metrics, projectorPostgres);
            LeaderboardService readApiPod = new LeaderboardService(
                    redisTemplate, new DiscountService(), keyspace16, readApiPostgres,
                    true, 0L, 5_000L, 0L, metrics);

            KafkaConnectionDetails connDetails = () -> List.of(kafka.getBootstrapServers());
            LeaderboardSnapshotService adminPod = new LeaderboardSnapshotService(
                    redisTemplate, applyService, keyspace16, readApiPod, connDetails,
                    null, metrics, deltaTopic, "v3-group", 1, 86_400L, snapshotDir.toString()
            );

            // Pick two companies hashing to DIFFERENT shards out of 16 so we can test skewed shard checkpoints (V2-05)
            String companyShardLow = findCompanyForShard(keyspace16, 0);
            String companyShardHigh = findCompanyForShard(keyspace16, 7);

            Instant t0 = Instant.parse("2026-11-30T08:00:00Z");
            List<CompanyRewardDelta> kafkaDeltas = List.of(
                    new CompanyRewardDelta("D-V3-0", companyShardLow, 100L, t0, t0.plusMillis(200), 1),  // offset 0
                    new CompanyRewardDelta("D-V3-1", companyShardLow, 200L, t0, t0.plusMillis(200), 1),  // offset 1
                    new CompanyRewardDelta("D-V3-2", companyShardHigh, 150L, t0, t0.plusMillis(200), 1), // offset 2
                    new CompanyRewardDelta("D-V3-3", companyShardHigh, 50L, t0, t0.plusMillis(200), 1)   // offset 3
            );
            produceDeltas(deltaTopic, kafkaDeltas);

            // Projector applies offsets 0..2 normally (batch 1): Shard 0=300 (cp=1), Shard 7=150 (cp=2)
            projectorPod.consume(List.of(
                    new ConsumerRecord<>(deltaTopic, 0, 0L, companyShardLow, kafkaDeltas.get(0)),
                    new ConsumerRecord<>(deltaTopic, 0, 1L, companyShardLow, kafkaDeltas.get(1)),
                    new ConsumerRecord<>(deltaTopic, 0, 2L, companyShardHigh, kafkaDeltas.get(2))
            ));

            // Immediately Read API Pod reads authoritative balance from PostgreSQL 16 + rank from Redis 16 shards!
            var discountDecision = readApiPod.discountWithSource(companyShardLow);
            assertEquals(LeaderboardService.SOURCE_AUTHORITATIVE_LEDGER, discountDecision.balanceSource());
            assertEquals(300L, discountDecision.response().points());
            assertEquals(5, discountDecision.response().discountPercent());
            CompanySettlementResponse settlement = readApiPod.settlement(companyShardLow, 10);
            assertEquals(2, settlement.recentEntries().size());

            // Capture V3 snapshot with SKEWED per-shard checkpoints (Shard 0 checkpoint=1, Shard 7 checkpoint=2)
            LeaderboardSnapshot.SnapshotMetadata snapMeta = adminPod.captureSnapshot();
            assertEquals(450L, snapMeta.totalPoints());

            // Simulate additional offset 3 arriving on Shard 7 AFTER snapshot
            projectorPod.consume(List.of(
                    new ConsumerRecord<>(deltaTopic, 0, 3L, companyShardHigh, kafkaDeltas.get(3))
            ));
            assertEquals(200L, readApiPod.points(companyShardHigh).points());

            // Erase processed-delta markers on Shard 7 so checkpoint vector alone (Shard 7 cp=2 > Shard 0 cp=1)
            // prevents double-counting offset 2 (150L) when replaying from minBarrier+1 (offset 2).
            long todayBucket = t0.getEpochSecond() / 86_400L;
            redisTemplate.delete(keyspace16.shard(7).processedDeltaBucketKey(todayBucket));

            // Produce suffix deltas (offsets 4 & 5) only to Kafka (V1 still serves 300/200 while V2 builds 350/250)
            // so concurrent readers detect any torn mixed-generation (e.g. 350/200 or 300/250) immediately.
            List<CompanyRewardDelta> rebuildOnlySuffix = List.of(
                    new CompanyRewardDelta("D-V3-4", companyShardLow, 50L, t0, t0.plusMillis(200), 1),
                    new CompanyRewardDelta("D-V3-5", companyShardHigh, 50L, t0, t0.plusMillis(200), 1)
            );
            produceDeltas(deltaTopic, rebuildOnlySuffix);

            AtomicBoolean reading = new AtomicBoolean(true);
            AtomicInteger mixedGenerationReads = new AtomicInteger(0);
            AtomicInteger observedV1 = new AtomicInteger(0);
            AtomicInteger observedV2 = new AtomicInteger(0);
            CountDownLatch started = new CountDownLatch(1);
            try (var pool = Executors.newFixedThreadPool(2)) {
                Future<?> readerFuture = pool.submit(() -> {
                    started.countDown();
                    while (reading.get()) {
                        var top = readApiPod.top(10);
                        long low = 0L;
                        long high = 0L;
                        for (var entry : top.entries()) {
                            if (companyShardLow.equals(entry.companyId())) low = entry.points();
                            if (companyShardHigh.equals(entry.companyId())) high = entry.points();
                        }
                        if (low == 300L && high == 200L) {
                            observedV1.incrementAndGet();
                        } else if (low == 350L && high == 250L) {
                            observedV2.incrementAndGet();
                        } else {
                            mixedGenerationReads.incrementAndGet();
                        }
                    }
                });
                assertTrue(started.await(2, TimeUnit.SECONDS));

                // Execute 16-shard atomic generation rebuild (Finding V2-04 & V2-05)
                LeaderboardSnapshot.RebuildReport report = adminPod.rebuild(snapMeta.snapshotId(), false);
                assertNotNull(adminPod.currentActiveGeneration());
                assertEquals(600L, report.totalPointsAfterRebuild(),
                        "Rebuilding with skewed shard checkpoints must recover exact 600 pts without double-counting offset 2");

                reading.set(false);
                readerFuture.get(5, TimeUnit.SECONDS);
            }
            assertEquals(0, mixedGenerationReads.get(), "No reader must ever observe mixed-generation shards during 16-shard cutover");
            assertTrue(observedV1.get() > 0, "Live V1 should keep serving cleanly during shadow rebuild");

            // After cutover, verify Read API reads exact rebuilt V2 balances across shards 0 and 7
            String genAfterRebuild = adminPod.currentActiveGeneration();
            assertNotNull(genAfterRebuild);
            assertEquals(350L, readApiPod.points(companyShardLow).points());
            assertEquals(250L, readApiPod.points(companyShardHigh).points());

            // Settle suffix deltas into Postgres truth (350 + 250 = 600) and verify reconciler repairs Redis drift
            assertEquals(2, projectorPostgres.settleDeltaBatch(rebuildOnlySuffix));
            assertEquals(350L, readApiPod.discountWithSource(companyShardLow).response().points());

            String activeBoardLow = keyspace16.withGeneration(genAfterRebuild).shard(0).leaderboardKey();
            redisTemplate.opsForZSet().add(activeBoardLow, companyShardLow, 10.0);
            assertEquals(10L, readApiPod.points(companyShardLow).points());
            assertEquals(350L, readApiPod.discountWithSource(companyShardLow).response().points());

            LeaderboardReconciliationService reconciler = new LeaderboardReconciliationService(
                    readApiPostgres, redisTemplate, keyspace16, readApiPod, metrics, false, true, 100);
            var recReport = reconciler.reconcile(true);
            assertEquals(1, recReport.driftedCompanies());
            assertEquals(1, recReport.repairedCompanies());
            assertEquals(340L, recReport.totalAbsDriftPoints());
            assertEquals(350L, readApiPod.points(companyShardLow).points());

            // Second generation rebuild + rollback back to genAfterRebuild proves previous generation retention & atomic rollback
            LeaderboardSnapshot.RebuildReport secondRebuild = adminPod.rebuild(snapMeta.snapshotId(), false);
            assertEquals(600L, secondRebuild.totalPointsAfterRebuild());
            assertTrue(!genAfterRebuild.equals(adminPod.currentActiveGeneration()));
            assertEquals(genAfterRebuild, adminPod.rollbackGeneration(genAfterRebuild));
            assertEquals(genAfterRebuild, adminPod.currentActiveGeneration());
        } finally {
            redisFactory.destroy();
        }
    }

    private static String findCompanyForShard(LeaderboardKeyspace keyspace, int targetShard) {
        for (int i = 0; i < 10_000; i++) {
            String candidate = "CO-SHARD-" + targetShard + "-" + i;
            if (keyspace.shardForCompany(candidate) == targetShard) {
                return candidate;
            }
        }
        throw new IllegalStateException("Could not find company hashing to shard " + targetShard);
    }

    private static void createTopic(String topic, int partitions) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all().get(15, TimeUnit.SECONDS);
        }
    }

    private static void produceDeltas(String topic, List<CompanyRewardDelta> deltas) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        JsonMapper mapper = JsonMapper.builder().build();
        try (var valueSerializer = new JacksonJsonSerializer<CompanyRewardDelta>(mapper).noTypeInfo();
             KafkaProducer<String, CompanyRewardDelta> producer =
                     new KafkaProducer<>(props, new StringSerializer(), valueSerializer)) {
            for (CompanyRewardDelta d : deltas) {
                producer.send(new ProducerRecord<>(topic, 0, d.companyId(), d)).get(10, TimeUnit.SECONDS);
            }
            producer.flush();
        }
    }
}
