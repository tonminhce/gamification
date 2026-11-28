package com.vnpt.einvoice.gamification.snapshot;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardApplyService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardKeyspace;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.DefaultTypedTuple;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Stage 3 disaster-recovery service implementing atomic barrier-consistent ZSET + partition-offset
 * snapshots, distributed rebuild-lock fencing, barrier delta-marker reconstruction from Kafka, and
 * deterministic suffix replay rebuilds.
 */
@Service
@ConditionalOnProperty(name = "app.roles.admin-enabled", havingValue = "true", matchIfMissing = true)
public class LeaderboardSnapshotService {

    private static final Logger log = LoggerFactory.getLogger(LeaderboardSnapshotService.class);
    private static final long SECONDS_PER_DAY = 86_400L;
    private static final long REBUILD_LOCK_TTL_MS = 120_000L;
    private static final int CAPTURE_PENDING_MAX_ATTEMPTS = 8;
    private static final long CAPTURE_PENDING_BACKOFF_MS = 25L;

    private static final String CAPTURE_LUA = """
            local partitionCount = tonumber(ARGV[1])
            if redis.call('EXISTS', KEYS[2 + 2 * partitionCount]) == 1 then
                return redis.error_reply('rebuild in progress')
            end
            for i = 1, partitionCount do
                if redis.call('EXISTS', KEYS[1 + partitionCount + i]) == 1 then
                    return redis.error_reply('pending delta batch in flight')
                end
            end
            local checkpoints = {}
            for i = 1, partitionCount do
                checkpoints[i] = redis.call('GET', KEYS[1 + i]) or '-1'
            end
            local entries = redis.call('ZREVRANGE', KEYS[1], 0, -1, 'WITHSCORES')
            return { checkpoints, entries }
            """;

    private static final String RELEASE_LOCK_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('DEL', KEYS[1])
            end
            return 0
            """;

    private final StringRedisTemplate redisTemplate;
    private final LeaderboardApplyService applyService;
    private final LeaderboardKeyspace keyspace;
    private final LeaderboardService leaderboardService;
    private final KafkaConnectionDetails kafkaConnectionDetails;
    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final RewardMetrics metrics;
    private final JsonMapper jsonMapper;
    private final String deltaTopic;
    private final String consumerGroupId;
    private final int partitions;
    private final long markerTtlSeconds;
    private final Path snapshotDir;
    private final DefaultRedisScript<List<?>> captureScript;
    private final DefaultRedisScript<Long> releaseLockScript;

    @Autowired
    public LeaderboardSnapshotService(
            StringRedisTemplate redisTemplate,
            LeaderboardApplyService applyService,
            LeaderboardKeyspace keyspace,
            @Autowired(required = false) LeaderboardService leaderboardService,
            KafkaConnectionDetails kafkaConnectionDetails,
            @Autowired(required = false) KafkaListenerEndpointRegistry listenerRegistry,
            RewardMetrics metrics,
            @Value("${app.kafka.delta-topic}") String deltaTopic,
            @Value("${spring.kafka.consumer.group-id:einvoice-gamification}") String consumerGroupId,
            @Value("${app.kafka.delta-partitions:${app.kafka.partitions:12}}") int partitions,
            @Value("${app.reward.batch-marker-ttl-seconds:604800}") long markerTtlSeconds,
            @Value("${app.snapshot.dir:./data/snapshots}") String snapshotDir
    ) {
        this.redisTemplate = redisTemplate;
        this.applyService = applyService;
        this.keyspace = keyspace;
        this.leaderboardService = leaderboardService;
        this.kafkaConnectionDetails = kafkaConnectionDetails;
        this.listenerRegistry = listenerRegistry;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        this.jsonMapper = JsonMapper.builder().build();
        this.deltaTopic = deltaTopic;
        this.consumerGroupId = consumerGroupId;
        this.partitions = Math.max(1, partitions);
        this.markerTtlSeconds = Math.max(60L, markerTtlSeconds);
        this.snapshotDir = Path.of(snapshotDir);

        this.captureScript = new DefaultRedisScript<>();
        this.captureScript.setScriptText(CAPTURE_LUA);
        this.captureScript.setResultType(rawListResultClass());

        this.releaseLockScript = new DefaultRedisScript<>();
        this.releaseLockScript.setScriptText(RELEASE_LOCK_LUA);
        this.releaseLockScript.setResultType(Long.class);

        LeaderboardSnapshot.SnapshotMetadata existing = latestSnapshotMetadata();
        this.metrics.updateLastSnapshotTime(existing != null ? existing.capturedAt() : Instant.now());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Class<List<?>> rawListResultClass() {
        return (Class<List<?>>) (Class) List.class;
    }

    public List<String> captureScriptKeys() {
        List<String> keys = new ArrayList<>(2 + 2 * partitions);
        keys.add(keyspace.leaderboardKey());
        for (int p = 0; p < partitions; p++) {
            keys.add(keyspace.checkpointKey(deltaTopic + ":" + p));
        }
        for (int p = 0; p < partitions; p++) {
            keys.add(keyspace.deltaBatchKey(deltaTopic + ":" + p));
        }
        keys.add(keyspace.rebuildLockKey());
        return keys;
    }

    public LeaderboardSnapshot.SnapshotMetadata captureSnapshot() {
        List<String> keys = captureScriptKeys();
        List<?> raw = executeCaptureWithPendingRetry(keys);
        if (raw == null || raw.size() < 2) {
            throw new IllegalStateException("Snapshot Lua capture returned incomplete payload");
        }

        List<?> rawCheckpoints = (List<?>) raw.get(0);
        Map<Integer, Long> partitionOffsets = new TreeMap<>();
        boolean hasMissingCheckpoint = false;
        for (int p = 0; p < rawCheckpoints.size(); p++) {
            long cp = Long.parseLong(rawCheckpoints.get(p).toString());
            partitionOffsets.put(p, cp);
            if (cp < 0L) {
                hasMissingCheckpoint = true;
            }
        }
        if (hasMissingCheckpoint) {
            fillMissingCheckpointsFromCommittedOffsets(partitionOffsets);
        }

        List<?> rawEntries = (List<?>) raw.get(1);
        List<LeaderboardSnapshot.SnapshotEntry> entries = new ArrayList<>(rawEntries.size() / 2);
        long totalPoints = 0L;
        for (int i = 0; i + 1 < rawEntries.size(); i += 2) {
            String companyId = rawEntries.get(i).toString();
            long points = Math.round(Double.parseDouble(rawEntries.get(i + 1).toString()));
            entries.add(new LeaderboardSnapshot.SnapshotEntry(companyId, points));
            totalPoints += points;
        }

        Instant now = Instant.now();
        String snapshotId = "snap-" + now.toEpochMilli();
        LeaderboardSnapshot snapshot = new LeaderboardSnapshot(
                snapshotId,
                now,
                keyspace.leaderboardKey(),
                deltaTopic,
                partitions,
                partitionOffsets,
                entries,
                totalPoints,
                Map.of(),
                markerTtlSeconds * 1000L
        );

        persistSnapshot(snapshot);
        metrics.recordSnapshotCaptured();
        log.info("Captured leaderboard snapshot id={} companies={} totalPoints={}",
                snapshotId, entries.size(), totalPoints);
        return snapshot.metadata();
    }

    private List<?> executeCaptureWithPendingRetry(List<String> keys) {
        for (int attempt = 1; attempt <= CAPTURE_PENDING_MAX_ATTEMPTS; attempt++) {
            try {
                return redisTemplate.execute(captureScript, keys, Integer.toString(partitions));
            } catch (DataAccessException ex) {
                Throwable cause = ex.getMostSpecificCause();
                String msg = cause.getMessage();
                if (msg != null && msg.contains("pending delta batch in flight") && attempt < CAPTURE_PENDING_MAX_ATTEMPTS) {
                    try {
                        Thread.sleep(CAPTURE_PENDING_BACKOFF_MS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Interrupted waiting for pending delta batch before snapshot", interrupted);
                    }
                    continue;
                }
                throw ex;
            }
        }
        throw new IllegalStateException("Exceeded retries waiting for pending delta batch to clear");
    }

    public LeaderboardSnapshot.SnapshotMetadata latestSnapshotMetadata() {
        LeaderboardSnapshot latest = loadLatestSnapshot();
        return latest != null ? latest.metadata() : null;
    }

    public synchronized LeaderboardSnapshot.RebuildReport rebuild(String snapshotId, boolean coldReplayFromKafka) {
        long startNanos = System.nanoTime();
        LeaderboardSnapshot snapshot = null;
        if (!coldReplayFromKafka) {
            snapshot = (snapshotId == null || snapshotId.isBlank())
                    ? loadLatestSnapshot()
                    : loadSnapshot(snapshotId);
            if (snapshot == null) {
                throw new IllegalArgumentException("Snapshot not found: " + snapshotId);
            }
        }

        MessageListenerContainer container = stopProjectorContainer();
        String lockToken = UUID.randomUUID().toString();
        Boolean acquired = redisTemplate.opsForValue().setIfAbsent(
                keyspace.rebuildLockKey(),
                lockToken,
                Duration.ofMillis(REBUILD_LOCK_TTL_MS)
        );
        if (!Boolean.TRUE.equals(acquired)) {
            if (container != null && !container.isRunning()) {
                container.start();
            }
            throw new IllegalStateException("Concurrent rebuild already in progress");
        }

        try {
            clearNamespaceExceptLock();

            int restoredCompanies = 0;
            int restoredMarkers = 0;
            Map<Integer, Long> barrierOffsets = Map.of();

            if (snapshot != null) {
                restoredCompanies = restoreEntries(snapshot);
                restoreCheckpoints(snapshot);
                restoredMarkers += restoreDeltaMarkers(snapshot);
                barrierOffsets = snapshot.partitionOffsets();
            }

            KafkaRebuildResult kafkaResult = executeKafkaRebuild(snapshot, barrierOffsets, lockToken);
            restoredMarkers += kafkaResult.reconstructedBarrierMarkers;

            if (leaderboardService != null) {
                leaderboardService.invalidateTopCache();
            }

            long totalPointsAfter = readLeaderboardTotalPoints();
            long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            metrics.recordSnapshotRebuilt();

            log.info("Leaderboard rebuild finished: snapshot={} cold={} restoredCompanies={} restoredMarkers={} replayed={} applied={} totalPoints={} durationMs={}",
                    snapshot != null ? snapshot.snapshotId() : "NONE",
                    coldReplayFromKafka,
                    restoredCompanies,
                    restoredMarkers,
                    kafkaResult.replayedRecords,
                    kafkaResult.appliedRecords,
                    totalPointsAfter,
                    durationMs);

            return new LeaderboardSnapshot.RebuildReport(
                    snapshot != null ? snapshot.snapshotId() : null,
                    coldReplayFromKafka,
                    restoredCompanies,
                    restoredMarkers,
                    kafkaResult.replayedRecords,
                    kafkaResult.appliedRecords,
                    totalPointsAfter,
                    durationMs
            );
        } finally {
            try {
                redisTemplate.execute(releaseLockScript, List.of(keyspace.rebuildLockKey()), lockToken);
            } catch (Exception ex) {
                log.warn("Failed to release rebuild lock cleanly", ex);
            }
            if (container != null && !container.isRunning()) {
                container.start();
            }
        }
    }

    private void persistSnapshot(LeaderboardSnapshot snapshot) {
        try {
            Files.createDirectories(snapshotDir);
            Path target = snapshotDir.resolve(snapshot.snapshotId() + ".json");
            Path tmp = snapshotDir.resolve(snapshot.snapshotId() + ".json.tmp");
            try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(tmp), 65_536)) {
                jsonMapper.writerWithDefaultPrettyPrinter().writeValue(out, snapshot);
            }
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to write snapshot " + snapshot.snapshotId(), ex);
        }
    }

    private LeaderboardSnapshot loadLatestSnapshot() {
        if (!Files.exists(snapshotDir)) {
            return null;
        }
        try (Stream<Path> files = Files.list(snapshotDir)) {
            return files
                    .filter(p -> p.getFileName().toString().startsWith("snap-") && p.getFileName().toString().endsWith(".json"))
                    .max(Comparator.comparing(p -> p.getFileName().toString()))
                    .map(this::readSnapshotFile)
                    .orElse(null);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to list snapshots", ex);
        }
    }

    private LeaderboardSnapshot loadSnapshot(String snapshotId) {
        if (snapshotId.contains("..") || snapshotId.contains("/") || snapshotId.contains("\\")) {
            throw new IllegalArgumentException("Invalid snapshotId");
        }
        Path path = snapshotDir.resolve(snapshotId + ".json");
        if (!Files.exists(path)) {
            return null;
        }
        return readSnapshotFile(path);
    }

    private LeaderboardSnapshot readSnapshotFile(Path path) {
        try (InputStream in = new BufferedInputStream(Files.newInputStream(path), 65_536)) {
            return jsonMapper.readValue(in, LeaderboardSnapshot.class);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to read snapshot " + path, ex);
        }
    }

    private MessageListenerContainer stopProjectorContainer() {
        if (listenerRegistry == null) {
            return null;
        }
        MessageListenerContainer container = listenerRegistry.getListenerContainer("leaderboardProjector");
        if (container != null && container.isRunning()) {
            CountDownLatch stopped = new CountDownLatch(1);
            container.stop(stopped::countDown);
            try {
                if (!stopped.await(15, TimeUnit.SECONDS)) {
                    log.warn("Timed out waiting 15s for leaderboardProjector listener to stop before rebuild");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
        return container;
    }

    private void clearNamespaceExceptLock() {
        byte[] lockBytes = keyspace.rebuildLockKey().getBytes(StandardCharsets.UTF_8);
        ScanOptions options = ScanOptions.scanOptions().match(keyspace.scanPattern()).count(1000).build();
        redisTemplate.execute((RedisCallback<Void>) connection -> {
            List<byte[]> batch = new ArrayList<>(500);
            try (Cursor<byte[]> cursor = connection.keyCommands().scan(options)) {
                while (cursor.hasNext()) {
                    byte[] key = cursor.next();
                    if (!Arrays.equals(key, lockBytes)) {
                        batch.add(key);
                        if (batch.size() >= 500) {
                            connection.keyCommands().del(batch.toArray(byte[][]::new));
                            batch.clear();
                        }
                    }
                }
            }
            if (!batch.isEmpty()) {
                connection.keyCommands().del(batch.toArray(byte[][]::new));
            }
            return null;
        });
    }

    private int restoreEntries(LeaderboardSnapshot snapshot) {
        List<LeaderboardSnapshot.SnapshotEntry> entries = snapshot.entries();
        if (entries.isEmpty()) {
            return 0;
        }
        String leaderboardKey = keyspace.leaderboardKey();
        for (int start = 0; start < entries.size(); start += 1000) {
            int end = Math.min(entries.size(), start + 1000);
            Set<ZSetOperations.TypedTuple<String>> batch = new LinkedHashSet<>(end - start);
            for (int i = start; i < end; i++) {
                LeaderboardSnapshot.SnapshotEntry entry = entries.get(i);
                batch.add(new DefaultTypedTuple<>(entry.companyId(), (double) entry.points()));
            }
            redisTemplate.opsForZSet().add(leaderboardKey, batch);
        }
        return entries.size();
    }

    private void restoreCheckpoints(LeaderboardSnapshot snapshot) {
        Duration ttl = Duration.ofSeconds(markerTtlSeconds);
        for (Map.Entry<Integer, Long> entry : snapshot.partitionOffsets().entrySet()) {
            if (entry.getValue() >= 0L) {
                String key = keyspace.checkpointKey(deltaTopic + ":" + entry.getKey());
                redisTemplate.opsForValue().set(key, Long.toString(entry.getValue()), ttl);
            }
        }
    }

    private int restoreDeltaMarkers(LeaderboardSnapshot snapshot) {
        if (snapshot.processedDeltaIdsByDay() == null || snapshot.processedDeltaIdsByDay().isEmpty()) {
            return 0;
        }
        return writeDeltaMarkersByDay(snapshot.processedDeltaIdsByDay());
    }

    private int writeDeltaMarkersByDay(Map<Long, ? extends java.util.Collection<String>> markersByDay) {
        Duration ttl = Duration.ofSeconds(markerTtlSeconds);
        int count = 0;
        for (Map.Entry<Long, ? extends java.util.Collection<String>> entry : markersByDay.entrySet()) {
            List<String> ids = entry.getValue() instanceof List<String> list
                    ? list
                    : new ArrayList<>(entry.getValue());
            if (ids.isEmpty()) {
                continue;
            }
            String key = keyspace.processedDeltaBucketKey(entry.getKey());
            for (int start = 0; start < ids.size(); start += 1000) {
                int end = Math.min(ids.size(), start + 1000);
                String[] chunk = ids.subList(start, end).toArray(String[]::new);
                redisTemplate.opsForSet().add(key, chunk);
                count += chunk.length;
            }
            redisTemplate.expire(key, ttl);
        }
        return count;
    }

    private KafkaRebuildResult executeKafkaRebuild(
            LeaderboardSnapshot snapshot,
            Map<Integer, Long> barrierOffsets,
            String lockToken
    ) {
        List<String> servers = kafkaConnectionDetails.getBootstrapServers();
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", servers));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "leaderboard-rebuild-" + System.nanoTime());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5000);

        try (JacksonJsonSerde<CompanyRewardDelta> deltaSerde =
                     new JacksonJsonSerde<>(CompanyRewardDelta.class, jsonMapper).noTypeInfo();
             KafkaConsumer<String, CompanyRewardDelta> consumer =
                     new KafkaConsumer<>(props, new StringDeserializer(), deltaSerde.deserializer())) {
            List<PartitionInfo> infos = consumer.partitionsFor(deltaTopic);
            if (infos == null || infos.isEmpty()) {
                return new KafkaRebuildResult(0, 0L, 0);
            }
            List<TopicPartition> topicPartitions = infos.stream()
                    .map(info -> new TopicPartition(deltaTopic, info.partition()))
                    .toList();
            consumer.assign(topicPartitions);

            Map<TopicPartition, Long> beginning = consumer.beginningOffsets(topicPartitions);
            Map<TopicPartition, Long> ending = consumer.endOffsets(topicPartitions);

            int reconstructedBarrierMarkers = 0;
            if (snapshot != null && !barrierOffsets.isEmpty()) {
                reconstructedBarrierMarkers = reconstructBarrierMarkers(
                        consumer,
                        topicPartitions,
                        beginning,
                        ending,
                        snapshot,
                        barrierOffsets
                );
            }

            ReplayStats suffixStats = replaySuffixAfterBarrier(
                    consumer,
                    topicPartitions,
                    beginning,
                    ending,
                    barrierOffsets,
                    lockToken
            );
            return new KafkaRebuildResult(
                    reconstructedBarrierMarkers,
                    suffixStats.replayedRecords,
                    suffixStats.appliedRecords
            );
        }
    }

    private int reconstructBarrierMarkers(
            KafkaConsumer<String, CompanyRewardDelta> consumer,
            List<TopicPartition> topicPartitions,
            Map<TopicPartition, Long> beginning,
            Map<TopicPartition, Long> ending,
            LeaderboardSnapshot snapshot,
            Map<Integer, Long> barrierOffsets
    ) {
        long horizonMs = snapshot.markerHorizonMs() > 0L
                ? snapshot.markerHorizonMs()
                : markerTtlSeconds * 1000L;
        long minWindowStartMs = Math.max(0L, snapshot.capturedAt().toEpochMilli() - horizonMs);
        long lookupTimestampMs = Math.max(0L, minWindowStartMs - 60_000L);
        long fallbackEpochDay = snapshot.capturedAt().getEpochSecond() / SECONDS_PER_DAY;

        Map<TopicPartition, Long> timeQuery = new LinkedHashMap<>();
        for (TopicPartition tp : topicPartitions) {
            long barrier = barrierOffsets.getOrDefault(tp.partition(), -1L);
            long endOffset = ending.getOrDefault(tp, 0L);
            if (barrier >= 0L && beginning.getOrDefault(tp, 0L) < endOffset && lookupTimestampMs > 0L) {
                timeQuery.put(tp, lookupTimestampMs);
            }
        }
        Map<TopicPartition, OffsetAndTimestamp> timeOffsets = timeQuery.isEmpty()
                ? Map.of()
                : consumer.offsetsForTimes(timeQuery);

        Map<TopicPartition, Long> barrierEndTargets = new LinkedHashMap<>();
        for (TopicPartition tp : topicPartitions) {
            long barrier = barrierOffsets.getOrDefault(tp.partition(), -1L);
            if (barrier < 0L) {
                continue;
            }
            long startOffset = beginning.getOrDefault(tp, 0L);
            long endOffset = ending.getOrDefault(tp, 0L);
            long targetExclusive = Math.min(endOffset, barrier + 1L);
            if (startOffset >= targetExclusive) {
                continue;
            }
            long scanStart = startOffset;
            if (lookupTimestampMs > 0L) {
                OffsetAndTimestamp oAt = timeOffsets.get(tp);
                if (oAt == null) {
                    continue;
                }
                scanStart = Math.max(startOffset, oAt.offset());
            }
            if (scanStart < targetExclusive) {
                consumer.seek(tp, scanStart);
                barrierEndTargets.put(tp, targetExclusive);
            }
        }

        if (barrierEndTargets.isEmpty()) {
            return 0;
        }

        Map<Long, Set<String>> markersByDay = new LinkedHashMap<>();
        long idleDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!barrierEndTargets.isEmpty()) {
            ConsumerRecords<String, CompanyRewardDelta> polled = consumer.poll(Duration.ofMillis(200));
            if (polled.isEmpty()) {
                if (System.nanoTime() >= idleDeadline) {
                    break;
                }
            } else {
                idleDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                for (TopicPartition tp : polled.partitions()) {
                    Long targetExclusive = barrierEndTargets.get(tp);
                    if (targetExclusive == null) {
                        continue;
                    }
                    for (ConsumerRecord<String, CompanyRewardDelta> record : polled.records(tp)) {
                        if (record.offset() >= targetExclusive) {
                            continue;
                        }
                        CompanyRewardDelta delta = record.value();
                        if (!EventValidation.isValidDelta(delta)) {
                            continue;
                        }
                        Instant windowStart = delta.windowStart();
                        if (windowStart != null && windowStart.toEpochMilli() < minWindowStartMs) {
                            continue;
                        }
                        long epochDay = windowStart != null
                                ? windowStart.getEpochSecond() / SECONDS_PER_DAY
                                : fallbackEpochDay;
                        markersByDay.computeIfAbsent(epochDay, ignored -> new LinkedHashSet<>()).add(delta.deltaId());
                    }
                }
            }
            barrierEndTargets.entrySet().removeIf(entry -> consumer.position(entry.getKey()) >= entry.getValue());
        }

        return markersByDay.isEmpty() ? 0 : writeDeltaMarkersByDay(markersByDay);
    }

    private ReplayStats replaySuffixAfterBarrier(
            KafkaConsumer<String, CompanyRewardDelta> consumer,
            List<TopicPartition> topicPartitions,
            Map<TopicPartition, Long> beginning,
            Map<TopicPartition, Long> ending,
            Map<Integer, Long> barrierOffsets,
            String lockToken
    ) {
        Map<TopicPartition, Long> pendingTargets = new LinkedHashMap<>();
        for (TopicPartition tp : topicPartitions) {
            long endOffset = ending.getOrDefault(tp, 0L);
            long startOffset = beginning.getOrDefault(tp, 0L);
            Long barrierOffset = barrierOffsets.get(tp.partition());
            long resumeOffset = (barrierOffset != null && barrierOffset >= 0L)
                    ? Math.max(startOffset, barrierOffset + 1L)
                    : startOffset;
            consumer.seek(tp, resumeOffset);
            if (resumeOffset < endOffset) {
                pendingTargets.put(tp, endOffset);
            }
        }

        long replayed = 0L;
        int applied = 0;
        long idleDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!pendingTargets.isEmpty()) {
            ConsumerRecords<String, CompanyRewardDelta> polled = consumer.poll(Duration.ofMillis(200));
            if (polled.isEmpty()) {
                if (System.nanoTime() >= idleDeadline) {
                    break;
                }
            } else {
                idleDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                for (TopicPartition tp : polled.partitions()) {
                    Long targetEnd = pendingTargets.get(tp);
                    if (targetEnd == null) {
                        continue;
                    }
                    List<ConsumerRecord<String, CompanyRewardDelta>> partitionRecords = polled.records(tp);
                    List<ConsumerRecord<String, CompanyRewardDelta>> bounded = new ArrayList<>(partitionRecords.size());
                    for (ConsumerRecord<String, CompanyRewardDelta> record : partitionRecords) {
                        if (record.offset() < targetEnd && EventValidation.isValidDelta(record.value())) {
                            bounded.add(record);
                        }
                    }
                    if (!bounded.isEmpty()) {
                        replayed += bounded.size();
                        applied += applyService.applyPartitionBatchWithLock(
                                bounded,
                                deltaTopic + ":" + tp.partition(),
                                lockToken
                        );
                    }
                }
            }
            pendingTargets.entrySet().removeIf(entry -> consumer.position(entry.getKey()) >= entry.getValue());
        }
        return new ReplayStats(replayed, applied);
    }

    private void fillMissingCheckpointsFromCommittedOffsets(Map<Integer, Long> partitionOffsets) {
        if (consumerGroupId == null || consumerGroupId.isBlank() || kafkaConnectionDetails == null) {
            return;
        }
        List<String> servers = kafkaConnectionDetails.getBootstrapServers();
        if (servers == null || servers.isEmpty()) {
            return;
        }
        Map<String, Object> adminProps = Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", servers),
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000
        );
        try (AdminClient admin = AdminClient.create(adminProps)) {
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(consumerGroupId).partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS);
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
                TopicPartition tp = entry.getKey();
                if (!deltaTopic.equals(tp.topic()) || entry.getValue() == null) {
                    continue;
                }
                long nextToConsume = entry.getValue().offset();
                if (nextToConsume > 0L) {
                    partitionOffsets.compute(tp.partition(), (p, existing) ->
                            (existing == null || existing < 0L) ? (nextToConsume - 1L) : existing);
                }
            }
        } catch (Exception ex) {
            log.debug("Could not inspect committed consumer group offsets for idle partitions", ex);
        }
    }

    private long readLeaderboardTotalPoints() {
        byte[] keyBytes = keyspace.leaderboardKey().getBytes(StandardCharsets.UTF_8);
        Long total = redisTemplate.execute((RedisCallback<Long>) connection -> {
            long sum = 0L;
            var tuples = connection.zSetCommands().zRangeWithScores(keyBytes, 0, -1);
            if (tuples != null) {
                for (var tuple : tuples) {
                    if (tuple.getScore() != null) {
                        sum += tuple.getScore().longValue();
                    }
                }
            }
            return sum;
        });
        return total != null ? total : 0L;
    }

    private record KafkaRebuildResult(int reconstructedBarrierMarkers, long replayedRecords, int appliedRecords) {
    }

    private record ReplayStats(long replayedRecords, int appliedRecords) {
    }
}
