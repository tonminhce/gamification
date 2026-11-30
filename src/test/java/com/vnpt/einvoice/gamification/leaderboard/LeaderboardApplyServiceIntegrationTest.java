package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.api.CompanySummaryResponse;
import com.vnpt.einvoice.gamification.api.RankResponse;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
class LeaderboardApplyServiceIntegrationTest {

    private static final LeaderboardKeyspace KEYSPACE = LeaderboardKeyspace.defaultKeyspace();
    private static final String LEADERBOARD = KEYSPACE.leaderboardKey();
    private static final String PROCESSED_DELTAS = KEYSPACE.processedDeltaSetPrefix();
    private static final long TTL_SECONDS = 604_800L;

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7.4-alpine")
            .withExposedPorts(6379);

    private LettuceConnectionFactory connectionFactory;
    private StringRedisTemplate redisTemplate;
    private LeaderboardApplyService service;
    private LeaderboardService leaderboardService;

    @BeforeEach
    void setUp() {
        connectionFactory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(
                redis.getHost(),
                redis.getMappedPort(6379)
        ));
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        redisTemplate.execute((RedisCallback<Object>) connection -> {
            connection.serverCommands().flushDb();
            return null;
        });
        service = new LeaderboardApplyService(
                redisTemplate,
                KEYSPACE,
                TTL_SECONDS,
                LeaderboardApplyService.DEFAULT_MAX_LUA_BATCH_DELTAS,
                RewardMetrics.noop()
        );
        leaderboardService = new LeaderboardService(redisTemplate, new DiscountService(), LEADERBOARD);
    }

    @AfterEach
    void tearDown() {
        connectionFactory.destroy();
    }

    @Test
    void appliesDeltasOnceWithBucketedTtlSet() {
        Instant windowStart = Instant.parse("2026-11-28T01:00:00Z");
        long epochDay = windowStart.getEpochSecond() / 86_400L;
        List<CompanyRewardDelta> deltas = List.of(
                delta("D-1", "COMPANY-A", 10, windowStart),
                delta("D-2", "COMPANY-A", 30, windowStart),
                delta("D-3", "COMPANY-B", 20, windowStart)
        );

        assertEquals(3, service.applyDeltas(deltas, "partition-0"));
        assertEquals(40.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMPANY-A"));
        assertEquals(20.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMPANY-B"));

        Long ttl = redisTemplate.getExpire(PROCESSED_DELTAS + ":" + epochDay);
        assertTrue(ttl != null && ttl > 0);

        assertEquals(0, service.applyDeltas(deltas, "partition-0"));
        assertEquals(40.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMPANY-A"));
    }

    @Test
    void appliesMultiDayBucketBatchWithoutCrossDayCollision() {
        Instant day1 = Instant.parse("2026-11-27T23:59:59Z");
        Instant day2 = Instant.parse("2026-11-28T00:00:01Z");
        long epochDay1 = day1.getEpochSecond() / 86_400L;
        long epochDay2 = day2.getEpochSecond() / 86_400L;

        List<CompanyRewardDelta> deltas = List.of(
                delta("D-MID-1", "COMPANY-A", 10, day1),
                delta("D-MID-2", "COMPANY-A", 20, day2)
        );

        assertEquals(2, service.applyDeltas(deltas, "partition-cross"));
        assertEquals(30.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMPANY-A"));
        assertTrue(Boolean.TRUE.equals(redisTemplate.opsForSet().isMember(PROCESSED_DELTAS + ":" + epochDay1, "D-MID-1")));
        assertTrue(Boolean.TRUE.equals(redisTemplate.opsForSet().isMember(PROCESSED_DELTAS + ":" + epochDay2, "D-MID-2")));
        assertEquals(0, service.applyDeltas(deltas, "partition-cross"));
    }

    @Test
    void skipsCheckpointedOffsetsAndHandlesControlRecordGaps() {
        Instant now = Instant.parse("2026-11-28T01:00:00Z");
        List<ConsumerRecord<String, CompanyRewardDelta>> firstPoll = List.of(
                record(delta("D-10", "COMPANY-A", 10, now), 10),
                record(delta("D-12", "COMPANY-B", 20, now), 12)
        );
        assertEquals(2, service.applyPartitionBatch(firstPoll, "company-reward-deltas:0"));
        assertEquals("12", redisTemplate.opsForValue().get(KEYSPACE.checkpointKey("company-reward-deltas:0")));

        List<ConsumerRecord<String, CompanyRewardDelta>> redelivery = List.of(
                record(delta("D-11-NEW", "COMPANY-A", 999, now), 11),
                record(delta("D-12-NEW", "COMPANY-B", 999, now), 12)
        );
        assertEquals(0, service.applyPartitionBatch(redelivery, "company-reward-deltas:0"));
        assertEquals(10.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMPANY-A"));
        assertEquals(20.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMPANY-B"));

        assertEquals(1, service.applyPartitionBatch(
                List.of(record(delta("D-15", "COMPANY-A", 50, now), 15)),
                "company-reward-deltas:0"
        ));
        assertEquals(60.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMPANY-A"));
        assertEquals("15", redisTemplate.opsForValue().get(KEYSPACE.checkpointKey("company-reward-deltas:0")));
    }

    @Test
    void recoversPendingMarkerAtomicallyAndRejectsPartialMismatchWithoutMutatingRedis() {
        Instant now = Instant.parse("2026-11-28T01:00:00Z");
        long epochDay = now.getEpochSecond() / 86_400L;
        String bucketKey = KEYSPACE.processedDeltaBucketKey(epochDay);
        String pendingKey = KEYSPACE.deltaBatchKey("company-reward-deltas:1");

        // Pre-seed COMP-ALREADY at scoreAfter (100) while COMP-PENDING is still at scoreBefore (0).
        redisTemplate.opsForZSet().add(LEADERBOARD, "COMP-ALREADY", 100.0);
        String mixedPendingJson = """
                {"state":"PENDING","buckets":[{"key":"%s","ids":["D-CRASH-MIX"]}],"companies":[{"companyId":"COMP-ALREADY","deltaPoints":40,"scoreBefore":60},{"companyId":"COMP-PENDING","deltaPoints":20,"scoreBefore":0}]}
                """.formatted(bucketKey).trim();
        redisTemplate.opsForValue().set(pendingKey, mixedPendingJson);

        assertEquals(0, service.applyDeltas(List.of(delta("D-CRASH-MIX", "COMP-PENDING", 20, now)), "company-reward-deltas:1"));
        assertEquals(100.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMP-ALREADY"));
        assertEquals(20.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMP-PENDING"));
        assertNull(redisTemplate.opsForValue().get(pendingKey));

        // Mismatch on second company must NOT mutate COMP-ALREADY or write D-BAD to the processed set.
        String badMarker = """
                {"state":"PENDING","buckets":[{"key":"%s","ids":["D-BAD"]}],"companies":[{"companyId":"COMP-ALREADY","deltaPoints":10,"scoreBefore":100},{"companyId":"COMP-PENDING","deltaPoints":10,"scoreBefore":5}]}
                """.formatted(bucketKey).trim();
        redisTemplate.opsForValue().set(pendingKey, badMarker);

        assertThrows(
                DataAccessException.class,
                () -> service.applyDeltas(List.of(delta("D-NEW", "COMP-PENDING", 10, now)), "company-reward-deltas:1")
        );
        assertEquals(100.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMP-ALREADY"));
        assertFalse(Boolean.TRUE.equals(redisTemplate.opsForSet().isMember(bucketKey, "D-BAD")));
    }

    @Test
    void rejectsProjectorApplyWhenRebuildLockHeldAndAllowsMatchingLockToken() {
        Instant now = Instant.parse("2026-11-28T01:00:00Z");
        redisTemplate.opsForValue().set(KEYSPACE.rebuildLockKey(), "rebuild-token-xyz");

        List<ConsumerRecord<String, CompanyRewardDelta>> batch = List.of(
                record(delta("D-FENCE-1", "COMP-FENCE", 10, now), 1L)
        );

        // Remote projector pod without lock token must be rejected atomically in Lua
        DataAccessException rejected = assertThrows(
                DataAccessException.class,
                () -> service.applyPartitionBatch(batch, "company-reward-deltas:0")
        );
        assertTrue(rejected.getMostSpecificCause().getMessage().contains("rebuild in progress"));
        assertNull(redisTemplate.opsForZSet().score(LEADERBOARD, "COMP-FENCE"));

        // Mismatched lock token must also be rejected
        assertThrows(
                DataAccessException.class,
                () -> service.applyPartitionBatchWithLock(batch, "company-reward-deltas:0", "wrong-token")
        );

        // Matching rebuild token succeeds
        assertEquals(1, service.applyPartitionBatchWithLock(batch, "company-reward-deltas:0", "rebuild-token-xyz"));
        assertEquals(10.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMP-FENCE"));

        // Once lock is deleted, passing a stale non-empty token is rejected with 'rebuild lock lost'
        redisTemplate.delete(KEYSPACE.rebuildLockKey());
        assertThrows(
                DataAccessException.class,
                () -> service.applyPartitionBatchWithLock(
                        List.of(record(delta("D-FENCE-2", "COMP-FENCE", 10, now), 2L)),
                        "company-reward-deltas:0",
                        "rebuild-token-xyz"
                )
        );
    }

    @Test
    void chunksLargeBatchByMaxLuaBatchDeltas() {
        Instant now = Instant.parse("2026-11-28T01:00:00Z");
        LeaderboardApplyService chunkedService = new LeaderboardApplyService(
                redisTemplate,
                KEYSPACE,
                TTL_SECONDS,
                3,
                RewardMetrics.noop()
        );
        List<ConsumerRecord<String, CompanyRewardDelta>> records = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            records.add(record(delta("D-CHUNK-" + i, "COMP-CHUNK", 10, now), i));
        }

        assertEquals(10, chunkedService.applyPartitionBatch(records, "company-reward-deltas:2"));
        assertEquals(100.0, redisTemplate.opsForZSet().score(LEADERBOARD, "COMP-CHUNK"));
        assertEquals("9", redisTemplate.opsForValue().get(KEYSPACE.checkpointKey("company-reward-deltas:2")));
        assertEquals(0, chunkedService.applyPartitionBatch(records, "company-reward-deltas:2"));
    }

    @Test
    void rejectsNonPositiveDeltaPointsInJavaAndInLua() {
        Instant now = Instant.parse("2026-11-28T01:00:00Z");
        assertThrows(
                IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(delta("D-ZERO", "COMP-Z", 0, now)), "p0")
        );

        long epochDay = now.getEpochSecond() / 86_400L;
        DefaultRedisScript<Long> applyScript = new DefaultRedisScript<>();
        applyScript.setLocation(new ClassPathResource("scripts/apply_delta_batch.lua"));
        applyScript.setResultType(Long.class);
        assertThrows(
                DataAccessException.class,
                () -> redisTemplate.execute(
                        applyScript,
                        service.scriptKeysForMarker("p0", List.of(epochDay)),
                        Long.toString(TTL_SECONDS),
                        "1",
                        "-1",
                        "",
                        "-1",
                        "D-ZERO",
                        "COMP-Z",
                        "0",
                        "1"
                )
        );
    }

    @Test
    void computesCompetitionRankAndSummaryAtomically() {
        Instant now = Instant.parse("2026-11-28T01:00:00Z");
        service.applyDeltas(List.of(
                delta("D-1", "COMP-1", 1000, now),
                delta("D-2", "COMP-2", 500, now),
                delta("D-3", "COMP-3", 500, now),
                delta("D-4", "COMP-4", 100, now)
        ), "p0");

        assertEquals(new RankResponse("COMP-1", 1L), leaderboardService.rank("COMP-1"));
        assertEquals(new RankResponse("COMP-2", 2L), leaderboardService.rank("COMP-2"));
        assertEquals(new RankResponse("COMP-3", 2L), leaderboardService.rank("COMP-3"));
        assertEquals(new RankResponse("COMP-4", 4L), leaderboardService.rank("COMP-4"));
        assertEquals(new RankResponse("UNKNOWN", null), leaderboardService.rank("UNKNOWN"));

        assertEquals(
                new CompanySummaryResponse("COMP-1", 1000L, 1L, 15),
                leaderboardService.summary("COMP-1")
        );
        assertEquals(
                new CompanySummaryResponse("UNKNOWN", 0L, null, 0),
                leaderboardService.summary("UNKNOWN")
        );
    }

    private CompanyRewardDelta delta(String deltaId, String companyId, long points, Instant windowStart) {
        return new CompanyRewardDelta(
                deltaId,
                companyId,
                points,
                windowStart,
                windowStart.plusMillis(500),
                CompanyRewardDelta.SCHEMA_VERSION
        );
    }

    private ConsumerRecord<String, CompanyRewardDelta> record(CompanyRewardDelta delta, long offset) {
        return new ConsumerRecord<>("company-reward-deltas", 0, offset, delta.companyId(), delta);
    }
}
