package com.vnpt.einvoice.gamification.snapshot;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.exception.ConflictException;
import com.vnpt.einvoice.gamification.exception.DataLossDetectedException;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardApplyService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardKeyspace;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisKeyCommands;
import org.springframework.data.redis.connection.RedisSetCommands;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.connection.RedisZSetCommands;
import org.springframework.data.redis.connection.zset.Tuple;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LeaderboardSnapshotServiceTest {

    @TempDir
    Path snapshotDir;

    @Test
    @SuppressWarnings("unchecked")
    void snapshotMissingGaugeTracksAbsentAndCapturedSnapshotsAndLeavesAgeZeroWhenMissing() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                metrics,
                "company-reward-deltas",
                "einvoice-gamification",
                2,
                604_800L,
                snapshotDir.toString(),
                500L,
                5_000L
        );

        assertEquals(1.0, registry.get("gamification.snapshot.missing").gauge().value());
        assertEquals(0.0, registry.get("gamification.snapshot.age.seconds").gauge().value());

        doReturn(List.of(List.of("1", "2"), List.of("CO-1", "100")))
                .when(redisTemplate)
                .execute(any(RedisScript.class), anyList(), anyString());

        service.captureSnapshot();
        assertEquals(0.0, registry.get("gamification.snapshot.missing").gauge().value());

        // Restarting service against persisted snapshot initializes missing gauge to 0
        SimpleMeterRegistry restartRegistry = new SimpleMeterRegistry();
        new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                new RewardMetrics(restartRegistry),
                "company-reward-deltas",
                "einvoice-gamification",
                2,
                604_800L,
                snapshotDir.toString(),
                500L,
                5_000L
        );
        assertEquals(0.0, restartRegistry.get("gamification.snapshot.missing").gauge().value());
    }

    @Test
    @SuppressWarnings("unchecked")
    void captureSnapshotFetchesCommittedOffsetsBeforeReCaptureAndUsesActualPartitionCount() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        List<String> callTimeline = new ArrayList<>();

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                2,
                604_800L,
                snapshotDir.toString(),
                500L,
                5_000L
        ) {
            @Override
            protected int resolveActualPartitionCount() {
                callTimeline.add("partitions");
                return 4;
            }

            @Override
            protected Map<Integer, Long> fetchCommittedOffsets() {
                callTimeline.add("fetchCommitted");
                return Map.of(2, 17L, 3, 25L);
            }
        };

        // First CAPTURE_LUA sees missing (-1) on partitions 2 and 3; second CAPTURE_LUA captures post-committed ZSET
        when(redisTemplate.execute(any(RedisScript.class), anyList(), anyString())).thenAnswer(inv -> {
            callTimeline.add("captureLua");
            return callTimeline.stream().filter("captureLua"::equals).count() == 1L
                    ? List.of(List.of("10", "20", "-1", "-1"), List.of("CO-1", "90"))
                    : List.of(List.of("10", "20", "-1", "-1"), List.of("CO-1", "100"));
        });

        LeaderboardSnapshot.SnapshotMetadata meta = service.captureSnapshot();

        assertEquals(4, meta.partitionCount());
        assertEquals(Map.of(0, 10L, 1, 20L, 2, 17L, 3, 25L), meta.partitionOffsets());
        assertEquals(100L, meta.totalPoints());
        assertEquals(List.of("partitions", "captureLua", "fetchCommitted", "captureLua"), callTimeline);

        ArgumentCaptor<List<String>> keysCaptor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<String> argCaptor = ArgumentCaptor.forClass(String.class);
        verify(redisTemplate, atLeast(2)).execute(any(RedisScript.class), keysCaptor.capture(), argCaptor.capture());
        assertEquals("4", argCaptor.getValue());
        // 1 leaderboard + 4 checkpoints + 4 delta-batch + 1 rebuild-lock = 10 keys
        assertEquals(10, keysCaptor.getValue().size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void errorHandlingDeserializerSkipsPoisonPillsAndRebuildCountsInvalidDeltas() {
        JacksonJsonSerde<CompanyRewardDelta> deltaSerde =
                new JacksonJsonSerde<>(CompanyRewardDelta.class, JsonMapper.builder().build()).noTypeInfo();
        try (ErrorHandlingDeserializer<CompanyRewardDelta> deserializer =
                     new ErrorHandlingDeserializer<>(deltaSerde.deserializer())) {
            assertNull(deserializer.deserialize("company-reward-deltas", new RecordHeaders(), "{not-valid-json".getBytes(StandardCharsets.UTF_8)));
        }

        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        LeaderboardService leaderboardService = mock(LeaderboardService.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        Consumer<String, CompanyRewardDelta> consumer = mock(Consumer.class);

        RedisZSetCommands zSetCommands = stubBasicRebuildRedis(redisTemplate, List.of(
                Tuple.of("CO-OK".getBytes(StandardCharsets.UTF_8), 99.6),
                Tuple.of("CO-TWO".getBytes(StandardCharsets.UTF_8), 50.4)
        ));

        TopicPartition tp0 = new TopicPartition("company-reward-deltas", 0);
        when(consumer.partitionsFor("company-reward-deltas"))
                .thenReturn(List.of(new PartitionInfo("company-reward-deltas", 0, null, null, null)));
        when(consumer.beginningOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 0L));
        when(consumer.endOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 3L));

        Instant now = Instant.now();
        ConsumerRecord<String, CompanyRewardDelta> poisonNull =
                new ConsumerRecord<>("company-reward-deltas", 0, 0L, "CO-BAD", null);
        ConsumerRecord<String, CompanyRewardDelta> invalidDelta =
                new ConsumerRecord<>("company-reward-deltas", 0, 1L, "CO-BAD",
                        new CompanyRewardDelta("D-BAD", "CO-BAD", 0L, now, now, 1));
        ConsumerRecord<String, CompanyRewardDelta> validDelta =
                new ConsumerRecord<>("company-reward-deltas", 0, 2L, "CO-OK",
                        new CompanyRewardDelta("D-OK", "CO-OK", 150L, now, now, 1));

        AtomicLong position = new AtomicLong(0L);
        when(consumer.position(tp0)).thenAnswer(inv -> position.get());
        when(consumer.poll(any(Duration.class))).thenAnswer(inv -> {
            position.set(3L);
            return new ConsumerRecords<>(Map.of(tp0, List.of(poisonNull, invalidDelta, validDelta)), Map.of());
        });
        when(applyService.applyPartitionBatchWithLock(anyList(), anyString(), anyString())).thenReturn(1);

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                leaderboardService,
                null,
                null,
                metrics,
                "company-reward-deltas",
                "einvoice-gamification",
                1,
                604_800L,
                snapshotDir.toString(),
                500L,
                5_000L
        ) {
            @Override
            protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
                    Properties props,
                    Deserializer<CompanyRewardDelta> valueDeserializer
            ) {
                return consumer;
            }
        };

        LeaderboardSnapshot.RebuildReport report = service.rebuild(null, true);

        assertEquals(1L, report.replayedKafkaRecords());
        assertEquals(1, report.appliedKafkaRecords());
        // ZSCAN rounding: round(99.6) + round(50.4) = 100 + 50 = 150
        assertEquals(150L, report.totalPointsAfterRebuild());
        assertEquals(2.0, registry.counter("gamification.projector.deltas.invalid").count());
        verify(leaderboardService).invalidateTopCache();
        verify(zSetCommands).zScan(any(), any());
        verify(zSetCommands, never()).zRangeWithScores(any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    @SuppressWarnings("unchecked")
    void reconstructBarrierMarkersFlushesInBoundedTenThousandChunks() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        Consumer<String, CompanyRewardDelta> consumer = mock(Consumer.class);

        // Capture a snapshot first so snapshotId exists on disk
        doReturn(List.of(List.of("10499"), List.of("CO-1", "105000")))
                .when(redisTemplate)
                .execute(any(RedisScript.class), anyList(), anyString());

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                1,
                604_800L,
                snapshotDir.toString(),
                500L,
                5_000L
        ) {
            @Override
            protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
                    Properties props,
                    Deserializer<CompanyRewardDelta> valueDeserializer
            ) {
                return consumer;
            }
        };

        LeaderboardSnapshot.SnapshotMetadata meta = service.captureSnapshot();

        stubBasicRebuildRedis(redisTemplate, List.of());
        TopicPartition tp0 = new TopicPartition("company-reward-deltas", 0);
        when(consumer.partitionsFor("company-reward-deltas"))
                .thenReturn(List.of(new PartitionInfo("company-reward-deltas", 0, null, null, null)));
        when(consumer.beginningOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 0L));
        when(consumer.endOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 10_500L));
        when(consumer.offsetsForTimes(any())).thenReturn(Map.of(tp0, new OffsetAndTimestamp(0L, 1L)));

        Instant now = Instant.now();
        List<ConsumerRecord<String, CompanyRewardDelta>> batch = new ArrayList<>(10_500);
        for (int i = 0; i < 10_500; i++) {
            batch.add(new ConsumerRecord<>("company-reward-deltas", 0, i, "CO-1",
                    new CompanyRewardDelta("D-BARRIER-" + i, "CO-1", 10L, now.minusMillis(500), now, 1)));
        }

        AtomicLong pos = new AtomicLong(0L);
        when(consumer.position(tp0)).thenAnswer(inv -> pos.get());
        when(consumer.poll(any(Duration.class))).thenAnswer(inv -> {
            pos.set(10_500L);
            return new ConsumerRecords<>(Map.of(tp0, batch), Map.of());
        });

        LeaderboardSnapshot.RebuildReport report = service.rebuild(meta.snapshotId(), false);

        assertEquals(10_500, report.restoredDeltaMarkers());
        // 1 pipeline for restoreEntries + 1 for restoreCheckpoints + 2 for 10,000-threshold flush (5k + 5k) + 1 final 500-marker flush
        verify(redisTemplate, atLeast(5)).executePipelined(any(RedisCallback.class));
        // Shadow rebuild never deletes live keys via RedisTemplate before cutover
        verify(redisTemplate, never()).delete(anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    void rebuildThrowsIllegalStateExceptionOnKafkaPollTimeoutWhenTargetsRemain() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        Consumer<String, CompanyRewardDelta> consumer = mock(Consumer.class);

        stubBasicRebuildRedis(redisTemplate, List.of());
        TopicPartition tp0 = new TopicPartition("company-reward-deltas", 0);
        when(consumer.partitionsFor("company-reward-deltas"))
                .thenReturn(List.of(new PartitionInfo("company-reward-deltas", 0, null, null, null)));
        when(consumer.beginningOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 0L));
        when(consumer.endOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 10L));
        when(consumer.position(tp0)).thenReturn(0L);
        when(consumer.poll(any(Duration.class))).thenReturn(ConsumerRecords.empty());

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                1,
                604_800L,
                snapshotDir.toString(),
                120L,
                5_000L
        ) {
            @Override
            protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
                    Properties props,
                    Deserializer<CompanyRewardDelta> valueDeserializer
            ) {
                return consumer;
            }
        };

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> service.rebuild(null, true));
        assertTrue(ex.getMessage().contains("Timed out waiting"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void rebuildFailsImmediatelyWhenPeriodicExtendLockReturnsZero() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        Consumer<String, CompanyRewardDelta> consumer = mock(Consumer.class);

        stubBasicRebuildRedis(redisTemplate, List.of());
        // Simulate extendLockScript returning 0L (lock ownership lost) and releaseLockScript returning 0L
        doReturn(0L).when(redisTemplate).execute(any(RedisScript.class), anyList(), anyString(), anyString());
        doReturn(0L).when(redisTemplate).execute(any(RedisScript.class), anyList(), anyString());

        TopicPartition tp0 = new TopicPartition("company-reward-deltas", 0);
        when(consumer.partitionsFor("company-reward-deltas"))
                .thenReturn(List.of(new PartitionInfo("company-reward-deltas", 0, null, null, null)));
        when(consumer.beginningOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 0L));
        when(consumer.endOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 5L));
        when(consumer.position(tp0)).thenReturn(0L);
        when(consumer.poll(any(Duration.class))).thenAnswer(inv -> {
            Thread.sleep(25L);
            return ConsumerRecords.empty();
        });

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                1,
                604_800L,
                snapshotDir.toString(),
                5_000L,
                15L
        ) {
            @Override
            protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
                    Properties props,
                    Deserializer<CompanyRewardDelta> valueDeserializer
            ) {
                return consumer;
            }
        };

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> service.rebuild(null, true));
        assertTrue(ex.getMessage().contains("Lost distributed rebuild lock ownership"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void concurrentLocalRebuildThrowsConflictExceptionImmediately() throws Exception {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        Consumer<String, CompanyRewardDelta> consumer = mock(Consumer.class);

        stubBasicRebuildRedis(redisTemplate, List.of());
        CountDownLatch enteredRebuild = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);

        when(consumer.partitionsFor("company-reward-deltas")).thenAnswer(inv -> {
            enteredRebuild.countDown();
            allowFinish.await(5, TimeUnit.SECONDS);
            return List.of();
        });

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                1,
                604_800L,
                snapshotDir.toString(),
                500L,
                5_000L
        ) {
            @Override
            protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
                    Properties props,
                    Deserializer<CompanyRewardDelta> valueDeserializer
            ) {
                return consumer;
            }
        };

        try (var pool = Executors.newSingleThreadExecutor()) {
            Future<LeaderboardSnapshot.RebuildReport> first = pool.submit(() -> service.rebuild(null, true));
            assertTrue(enteredRebuild.await(5, TimeUnit.SECONDS));

            assertThrows(ConflictException.class, () -> service.rebuild(null, true));

            allowFinish.countDown();
            first.get(5, TimeUnit.SECONDS);
        }
    }

    @SuppressWarnings("unchecked")
    private static RedisZSetCommands stubBasicRebuildRedis(StringRedisTemplate redisTemplate, List<Tuple> zScanTuples) {
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);

        RedisConnection conn = mock(RedisConnection.class);
        RedisKeyCommands keyCommands = mock(RedisKeyCommands.class);
        RedisZSetCommands zSetCommands = mock(RedisZSetCommands.class);
        RedisStringCommands stringCommands = mock(RedisStringCommands.class);
        RedisSetCommands setCommands = mock(RedisSetCommands.class);

        when(conn.keyCommands()).thenReturn(keyCommands);
        when(conn.zSetCommands()).thenReturn(zSetCommands);
        when(conn.stringCommands()).thenReturn(stringCommands);
        when(conn.setCommands()).thenReturn(setCommands);

        when(keyCommands.scan(any(ScanOptions.class))).thenAnswer(inv -> emptyCursor());
        when(zSetCommands.zScan(any(), any(ScanOptions.class))).thenAnswer(inv -> tupleCursor(zScanTuples));

        when(redisTemplate.execute(any(RedisCallback.class))).thenAnswer(inv -> {
            RedisCallback<?> cb = inv.getArgument(0);
            return cb.doInRedis(conn);
        });
        when(redisTemplate.executePipelined(any(RedisCallback.class))).thenAnswer(inv -> {
            RedisCallback<?> cb = inv.getArgument(0);
            cb.doInRedis(conn);
            return List.of();
        });
        doReturn(1L).when(redisTemplate).execute(any(RedisScript.class), anyList(), anyString());
        doReturn(1L).when(redisTemplate).execute(any(RedisScript.class), anyList(), anyString(), anyString());
        doReturn(1L).when(redisTemplate).execute(any(RedisScript.class), anyList(), anyString(), anyString(), anyString());
        return zSetCommands;
    }

    @Test
    @SuppressWarnings("unchecked")
    void rebuildFailsClosedWithDataLossDetectedExceptionWhenKafkaRetentionGapExists() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        Consumer<String, CompanyRewardDelta> consumer = mock(Consumer.class);

        doReturn(List.of(List.of("100"), List.of("CO-1", "1000")))
                .when(redisTemplate)
                .execute(any(RedisScript.class), anyList(), anyString());

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                1,
                604_800L,
                snapshotDir.toString(),
                500L,
                5_000L
        ) {
            @Override
            protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
                    Properties props,
                    Deserializer<CompanyRewardDelta> valueDeserializer
            ) {
                return consumer;
            }
        };

        LeaderboardSnapshot.SnapshotMetadata meta = service.captureSnapshot();
        stubBasicRebuildRedis(redisTemplate, List.of());

        TopicPartition tp0 = new TopicPartition("company-reward-deltas", 0);
        when(consumer.partitionsFor("company-reward-deltas"))
                .thenReturn(List.of(new PartitionInfo("company-reward-deltas", 0, null, null, null)));
        // Kafka pruned offsets 0..149 while snapshot barrier was 100 -> offsets 101..149 lost!
        when(consumer.beginningOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 150L));
        when(consumer.endOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 200L));

        DataLossDetectedException ex = assertThrows(
                DataLossDetectedException.class,
                () -> service.rebuild(meta.snapshotId(), false)
        );
        assertTrue(ex.getMessage().contains("retention gap"));

        // Cold rebuild also fails closed when earliestOffset > 0 unless allowDataGap=true
        DataLossDetectedException coldEx = assertThrows(
                DataLossDetectedException.class,
                () -> service.rebuild(null, true)
        );
        assertTrue(coldEx.getMessage().contains("pruned history"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void rebuildRenewsLockDuringSnapshotEntryRestorationWhenLockIntervalElapses() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService applyService = mock(LeaderboardApplyService.class);
        Consumer<String, CompanyRewardDelta> consumer = mock(Consumer.class);

        List<String> rawEntries = new ArrayList<>(12_000);
        for (int i = 0; i < 6_000; i++) {
            rawEntries.add("CO-" + i);
            rawEntries.add("10");
        }
        doReturn(List.of(List.of("0"), rawEntries))
                .when(redisTemplate)
                .execute(any(RedisScript.class), anyList(), anyString());

        LeaderboardSnapshotService service = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                LeaderboardKeyspace.defaultKeyspace(),
                null,
                null,
                null,
                RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                1,
                604_800L,
                snapshotDir.toString(),
                500L,
                10L
        ) {
            @Override
            protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
                    Properties props,
                    Deserializer<CompanyRewardDelta> valueDeserializer
            ) {
                return consumer;
            }
        };
        LeaderboardSnapshot.SnapshotMetadata meta = service.captureSnapshot();
        stubBasicRebuildRedis(redisTemplate, List.of());

        TopicPartition tp0 = new TopicPartition("company-reward-deltas", 0);
        when(consumer.partitionsFor("company-reward-deltas"))
                .thenReturn(List.of(new PartitionInfo("company-reward-deltas", 0, null, null, null)));
        when(consumer.beginningOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 0L));
        when(consumer.endOffsets(List.of(tp0))).thenReturn(Map.of(tp0, 1L));
        when(consumer.position(tp0)).thenReturn(1L);

        service.rebuild(meta.snapshotId(), false);
        // Renewed before cutover (at least 1 time via 2-arg extendLockScript)
        verify(redisTemplate, atLeast(1)).execute(any(RedisScript.class), anyList(), anyString(), anyString());
    }

    @SuppressWarnings("unchecked")
    private static Cursor<byte[]> emptyCursor() {
        Cursor<byte[]> cursor = mock(Cursor.class);
        when(cursor.hasNext()).thenReturn(false);
        return cursor;
    }

    @SuppressWarnings("unchecked")
    private static Cursor<Tuple> tupleCursor(List<Tuple> tuples) {
        Iterator<Tuple> iterator = tuples.iterator();
        Cursor<Tuple> cursor = mock(Cursor.class);
        when(cursor.hasNext()).thenAnswer(inv -> iterator.hasNext());
        when(cursor.next()).thenAnswer(inv -> iterator.next());
        return cursor;
    }
}
