package com.vnpt.einvoice.gamification.snapshot;

import com.vnpt.einvoice.gamification.config.KafkaSecurityConfigHelper;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.exception.ConflictException;
import com.vnpt.einvoice.gamification.exception.DataLossDetectedException;
import com.vnpt.einvoice.gamification.exception.IncompleteReplayException;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardApplyService;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardKeyspace;
import com.vnpt.einvoice.gamification.leaderboard.LeaderboardService;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.SetCondition;
import org.springframework.data.redis.connection.zset.Tuple;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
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
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * Stage 3 disaster-recovery service implementing:
 * <ul>
 *     <li>Atomic barrier-consistent ZSET + partition-offset snapshots ({@code CAPTURE_LUA})</li>
 *     <li>Distributed {@code rebuild-lock} fencing with full-lifecycle periodic TTL renewal</li>
 *     <li>Fail-closed Kafka retention-gap detection ({@link DataLossDetectedException}) and
 *         incomplete replay validation ({@link IncompleteReplayException})</li>
 *     <li>Zero-downtime versioned shadow leaderboard rebuild with atomic Lua {@code UNLINK}/{@code RENAME}
 *         cutover so live read/discount APIs never observe wiped zero balances during rebuild</li>
 * </ul>
 */
@Service
@ConditionalOnProperty(name = "app.roles.admin-enabled", havingValue = "true", matchIfMissing = true)
public class LeaderboardSnapshotService {

    private static final Logger log = LoggerFactory.getLogger(LeaderboardSnapshotService.class);
    private static final long SECONDS_PER_DAY = 86_400L;
    static final long REBUILD_LOCK_TTL_MS = 120_000L;
    private static final long DEFAULT_REBUILD_IDLE_TIMEOUT_MS = 15_000L;
    private static final long DEFAULT_LOCK_RENEW_INTERVAL_MS = 30_000L;
    private static final int CAPTURE_PENDING_MAX_ATTEMPTS = 8;
    private static final long CAPTURE_PENDING_BACKOFF_MS = 25L;
    static final int MARKER_FLUSH_THRESHOLD = 10_000;
    private static final int PIPELINE_BATCH_LIMIT = 5_000;
    private static final int REDIS_SET_COMMAND_CHUNK = 1_000;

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

    private static final String EXTEND_LOCK_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
            end
            return 0
            """;

    private static final String RELEASE_LOCK_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('DEL', KEYS[1])
            end
            return 0
            """;

    private static final String ACTIVATE_GENERATION_LUA = """
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then
                return redis.error_reply('rebuild lock lost')
            end
            redis.call('SET', KEYS[2], ARGV[2])
            return 1
            """;

    private static final String SWAP_SHADOW_TO_LIVE_LUA = """
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then
                return redis.error_reply('rebuild lock lost')
            end
            local oldCount = tonumber(ARGV[2]) or 0
            for i = 1, oldCount do
                redis.call('UNLINK', KEYS[3 + i])
            end
            if redis.call('EXISTS', KEYS[2]) == 1 then
                redis.call('RENAME', KEYS[2], KEYS[3])
            else
                redis.call('UNLINK', KEYS[3])
            end
            local pairStart = 3 + oldCount
            local pairCount = tonumber(ARGV[3]) or 0
            for i = 0, pairCount - 1 do
                local src = KEYS[pairStart + 1 + i * 2]
                local dst = KEYS[pairStart + 2 + i * 2]
                if redis.call('EXISTS', src) == 1 then
                    redis.call('RENAME', src, dst)
                end
            end
            return 1
            """;

    private final StringRedisTemplate redisTemplate;
    private final LeaderboardApplyService applyService;
    private final LeaderboardKeyspace keyspace;
    private final LeaderboardService leaderboardService;
    private final KafkaConnectionDetails kafkaConnectionDetails;
    private final KafkaProperties kafkaProperties;
    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final RewardMetrics metrics;
    private final JsonMapper jsonMapper;
    private final String deltaTopic;
    private final String consumerGroupId;
    private final int partitions;
    private final long markerTtlSeconds;
    private final long generationRetentionSeconds;
    private final Path snapshotDir;
    private final long rebuildIdleTimeoutNanos;
    private final long lockRenewIntervalNanos;
    private final DefaultRedisScript<List<?>> captureScript;
    private final DefaultRedisScript<Long> extendLockScript;
    private final DefaultRedisScript<Long> releaseLockScript;
    private final DefaultRedisScript<Long> swapShadowScript;
    private final DefaultRedisScript<Long> activateGenScript;
    private final AtomicBoolean localRebuildInProgress = new AtomicBoolean(false);

    public LeaderboardSnapshotService(
            StringRedisTemplate redisTemplate,
            LeaderboardApplyService applyService,
            LeaderboardKeyspace keyspace,
            LeaderboardService leaderboardService,
            KafkaConnectionDetails kafkaConnectionDetails,
            KafkaListenerEndpointRegistry listenerRegistry,
            RewardMetrics metrics,
            String deltaTopic,
            String consumerGroupId,
            int partitions,
            long markerTtlSeconds,
            String snapshotDir
    ) {
        this(
                redisTemplate,
                applyService,
                keyspace,
                leaderboardService,
                kafkaConnectionDetails,
                null,
                listenerRegistry,
                metrics,
                deltaTopic,
                consumerGroupId,
                partitions,
                markerTtlSeconds,
                snapshotDir,
                DEFAULT_REBUILD_IDLE_TIMEOUT_MS,
                DEFAULT_LOCK_RENEW_INTERVAL_MS
        );
    }

    @Autowired
    public LeaderboardSnapshotService(
            StringRedisTemplate redisTemplate,
            LeaderboardApplyService applyService,
            LeaderboardKeyspace keyspace,
            @Autowired(required = false) LeaderboardService leaderboardService,
            KafkaConnectionDetails kafkaConnectionDetails,
            @Autowired(required = false) KafkaProperties kafkaProperties,
            @Autowired(required = false) KafkaListenerEndpointRegistry listenerRegistry,
            RewardMetrics metrics,
            @Value("${app.kafka.delta-topic}") String deltaTopic,
            @Value("${spring.kafka.consumer.group-id:einvoice-gamification}") String consumerGroupId,
            @Value("${app.kafka.delta-partitions:${app.kafka.partitions:12}}") int partitions,
            @Value("${app.reward.batch-marker-ttl-seconds:604800}") long markerTtlSeconds,
            @Value("${app.snapshot.generation-retention-seconds:3600}") long generationRetentionSeconds,
            @Value("${app.snapshot.dir:./data/snapshots}") String snapshotDir
    ) {
        this(
                redisTemplate,
                applyService,
                keyspace,
                leaderboardService,
                kafkaConnectionDetails,
                kafkaProperties,
                listenerRegistry,
                metrics,
                deltaTopic,
                consumerGroupId,
                partitions,
                markerTtlSeconds,
                generationRetentionSeconds,
                snapshotDir,
                DEFAULT_REBUILD_IDLE_TIMEOUT_MS,
                DEFAULT_LOCK_RENEW_INTERVAL_MS
        );
    }

    LeaderboardSnapshotService(
            StringRedisTemplate redisTemplate,
            LeaderboardApplyService applyService,
            LeaderboardKeyspace keyspace,
            LeaderboardService leaderboardService,
            KafkaConnectionDetails kafkaConnectionDetails,
            KafkaListenerEndpointRegistry listenerRegistry,
            RewardMetrics metrics,
            String deltaTopic,
            String consumerGroupId,
            int partitions,
            long markerTtlSeconds,
            String snapshotDir,
            long rebuildIdleTimeoutMs,
            long lockRenewIntervalMs
    ) {
        this(
                redisTemplate,
                applyService,
                keyspace,
                leaderboardService,
                kafkaConnectionDetails,
                null,
                listenerRegistry,
                metrics,
                deltaTopic,
                consumerGroupId,
                partitions,
                markerTtlSeconds,
                3600L,
                snapshotDir,
                rebuildIdleTimeoutMs,
                lockRenewIntervalMs
        );
    }

    LeaderboardSnapshotService(
            StringRedisTemplate redisTemplate,
            LeaderboardApplyService applyService,
            LeaderboardKeyspace keyspace,
            LeaderboardService leaderboardService,
            KafkaConnectionDetails kafkaConnectionDetails,
            KafkaProperties kafkaProperties,
            KafkaListenerEndpointRegistry listenerRegistry,
            RewardMetrics metrics,
            String deltaTopic,
            String consumerGroupId,
            int partitions,
            long markerTtlSeconds,
            String snapshotDir,
            long rebuildIdleTimeoutMs,
            long lockRenewIntervalMs
    ) {
        this(
                redisTemplate,
                applyService,
                keyspace,
                leaderboardService,
                kafkaConnectionDetails,
                kafkaProperties,
                listenerRegistry,
                metrics,
                deltaTopic,
                consumerGroupId,
                partitions,
                markerTtlSeconds,
                3600L,
                snapshotDir,
                rebuildIdleTimeoutMs,
                lockRenewIntervalMs
        );
    }

    LeaderboardSnapshotService(
            StringRedisTemplate redisTemplate,
            LeaderboardApplyService applyService,
            LeaderboardKeyspace keyspace,
            LeaderboardService leaderboardService,
            KafkaConnectionDetails kafkaConnectionDetails,
            KafkaProperties kafkaProperties,
            KafkaListenerEndpointRegistry listenerRegistry,
            RewardMetrics metrics,
            String deltaTopic,
            String consumerGroupId,
            int partitions,
            long markerTtlSeconds,
            long generationRetentionSeconds,
            String snapshotDir,
            long rebuildIdleTimeoutMs,
            long lockRenewIntervalMs
    ) {
        this.redisTemplate = redisTemplate;
        this.applyService = applyService;
        this.keyspace = keyspace;
        this.leaderboardService = leaderboardService;
        this.kafkaConnectionDetails = kafkaConnectionDetails;
        this.kafkaProperties = kafkaProperties;
        this.listenerRegistry = listenerRegistry;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        this.jsonMapper = JsonMapper.builder().build();
        this.deltaTopic = deltaTopic;
        this.consumerGroupId = consumerGroupId;
        this.partitions = Math.max(1, partitions);
        this.markerTtlSeconds = Math.max(60L, markerTtlSeconds);
        this.generationRetentionSeconds = Math.max(60L, generationRetentionSeconds);
        this.snapshotDir = Path.of(snapshotDir);
        this.rebuildIdleTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(50L, rebuildIdleTimeoutMs));
        this.lockRenewIntervalNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(10L, lockRenewIntervalMs));

        this.captureScript = new DefaultRedisScript<>();
        this.captureScript.setScriptText(CAPTURE_LUA);
        this.captureScript.setResultType(rawListResultClass());

        this.extendLockScript = new DefaultRedisScript<>();
        this.extendLockScript.setScriptText(EXTEND_LOCK_LUA);
        this.extendLockScript.setResultType(Long.class);

        this.releaseLockScript = new DefaultRedisScript<>();
        this.releaseLockScript.setScriptText(RELEASE_LOCK_LUA);
        this.releaseLockScript.setResultType(Long.class);

        this.swapShadowScript = new DefaultRedisScript<>();
        this.swapShadowScript.setScriptText(SWAP_SHADOW_TO_LIVE_LUA);
        this.swapShadowScript.setResultType(Long.class);

        this.activateGenScript = new DefaultRedisScript<>();
        this.activateGenScript.setScriptText(ACTIVATE_GENERATION_LUA);
        this.activateGenScript.setResultType(Long.class);

        LeaderboardSnapshot.SnapshotMetadata existing = latestSnapshotMetadata();
        if (existing != null && existing.capturedAt() != null) {
            this.metrics.updateLastSnapshotTime(existing.capturedAt());
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Class<List<?>> rawListResultClass() {
        return (Class<List<?>>) (Class) List.class;
    }

    public List<String> captureScriptKeys() {
        return captureScriptKeys(partitions);
    }

    public List<String> captureScriptKeys(int partitionCount) {
        return captureScriptKeys(keyspace.shard(0), partitionCount);
    }

    private List<String> captureScriptKeys(LeaderboardKeyspace shardKs, int partitionCount) {
        int effectivePartitions = Math.max(1, partitionCount);
        List<String> keys = new ArrayList<>(2 + 2 * effectivePartitions);
        keys.add(shardKs.leaderboardKey());
        for (int p = 0; p < effectivePartitions; p++) {
            keys.add(shardKs.checkpointKey(deltaTopic + ":" + p));
        }
        for (int p = 0; p < effectivePartitions; p++) {
            keys.add(shardKs.deltaBatchKey(deltaTopic + ":" + p));
        }
        keys.add(shardKs.rebuildLockKey());
        return keys;
    }

    public LeaderboardSnapshot.SnapshotMetadata captureSnapshot() {
        int effectivePartitions = Math.max(partitions, resolveActualPartitionCount());
        String activeGen = currentActiveGeneration();
        LeaderboardKeyspace captureRoot = (activeGen != null && !activeGen.isBlank())
                ? keyspace.withGeneration(activeGen)
                : keyspace;
        int shards = captureRoot.shardCount();
        Map<Integer, Long> partitionOffsets = new TreeMap<>();
        Map<Integer, Map<Integer, Long>> shardPartitionOffsets = new TreeMap<>();
        List<LeaderboardSnapshot.SnapshotEntry> entries = new ArrayList<>();
        long totalPoints = 0L;

        for (int s = 0; s < shards; s++) {
            LeaderboardKeyspace shardKs = captureRoot.shard(s);
            List<String> keys = captureScriptKeys(shardKs, effectivePartitions);
            List<?> raw = executeCaptureWithPendingRetry(keys, effectivePartitions);
            if (raw == null || raw.size() < 2) {
                throw new IllegalStateException("Snapshot Lua capture returned incomplete payload");
            }

            List<?> rawCheckpoints = (List<?>) raw.get(0);
            Map<Integer, Long> preCaptureCommitted = Map.of();
            if (hasMissingCheckpoint(rawCheckpoints)) {
                preCaptureCommitted = fetchCommittedOffsets();
                if (!preCaptureCommitted.isEmpty()) {
                    raw = executeCaptureWithPendingRetry(keys, effectivePartitions);
                    if (raw == null || raw.size() < 2) {
                        throw new IllegalStateException("Snapshot Lua capture returned incomplete payload");
                    }
                    rawCheckpoints = (List<?>) raw.get(0);
                }
            }

            Map<Integer, Long> perShardMap = new TreeMap<>();
            for (int p = 0; p < rawCheckpoints.size(); p++) {
                long cp = Long.parseLong(rawCheckpoints.get(p).toString());
                if (cp < 0L) {
                    Long committed = preCaptureCommitted.get(p);
                    if (committed != null && committed >= 0L) {
                        cp = committed;
                    }
                }
                long finalCp = cp;
                perShardMap.put(p, finalCp);
                partitionOffsets.merge(p, finalCp, (a, b) -> {
                    if (a < 0L) return b;
                    if (b < 0L) return a;
                    return Math.min(a, b);
                });
            }
            shardPartitionOffsets.put(s, perShardMap);

            List<?> rawEntries = (List<?>) raw.get(1);
            for (int i = 0; i + 1 < rawEntries.size(); i += 2) {
                String companyId = rawEntries.get(i).toString();
                long points = Math.round(Double.parseDouble(rawEntries.get(i + 1).toString()));
                entries.add(new LeaderboardSnapshot.SnapshotEntry(companyId, points));
                totalPoints += points;
            }
        }

        Instant now = Instant.now();
        String snapshotId = "snap-" + now.toEpochMilli();
        LeaderboardSnapshot snapshot = new LeaderboardSnapshot(
                snapshotId,
                now,
                captureRoot.leaderboardKey(),
                deltaTopic,
                effectivePartitions,
                partitionOffsets,
                entries,
                totalPoints,
                Map.of(),
                markerTtlSeconds * 1000L,
                shardPartitionOffsets,
                activeGen
        );

        persistSnapshot(snapshot);
        metrics.recordSnapshotCaptured();
        log.info("Captured leaderboard snapshot id={} partitions={} shards={} companies={} totalPoints={} gen={}",
                snapshotId, effectivePartitions, shards, entries.size(), totalPoints, activeGen != null ? activeGen : "default");
        return snapshot.metadata();
    }

    private static boolean hasMissingCheckpoint(List<?> rawCheckpoints) {
        for (Object item : rawCheckpoints) {
            if (Long.parseLong(item.toString()) < 0L) {
                return true;
            }
        }
        return false;
    }

    private List<?> executeCaptureWithPendingRetry(List<String> keys, int partitionCount) {
        String partitionArg = Integer.toString(partitionCount);
        for (int attempt = 1; attempt <= CAPTURE_PENDING_MAX_ATTEMPTS; attempt++) {
            try {
                return redisTemplate.execute(captureScript, keys, partitionArg);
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

    public LeaderboardSnapshot.RebuildReport rebuild(String snapshotId, boolean coldReplayFromKafka) {
        return rebuild(snapshotId, coldReplayFromKafka, false);
    }

    public LeaderboardSnapshot.RebuildReport rebuild(
            String snapshotId,
            boolean coldReplayFromKafka,
            boolean allowDataGap
    ) {
        if (!localRebuildInProgress.compareAndSet(false, true)) {
            throw new ConflictException("Concurrent rebuild already in progress");
        }
        try {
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

            String lockToken = UUID.randomUUID().toString();
            int shards = keyspace.shardCount();
            List<LeaderboardKeyspace> acquiredLockShards = new ArrayList<>(shards + 1);
            try {
                if (shards > 1) {
                    Boolean acquiredGlobal = redisTemplate.opsForValue().setIfAbsent(
                            keyspace.rebuildLockKey(),
                            lockToken,
                            Duration.ofMillis(REBUILD_LOCK_TTL_MS)
                    );
                    if (!Boolean.TRUE.equals(acquiredGlobal)) {
                        throw new ConflictException("Concurrent rebuild already in progress");
                    }
                    acquiredLockShards.add(keyspace);
                }
                for (int s = 0; s < shards; s++) {
                    LeaderboardKeyspace shardKs = keyspace.shard(s);
                    Boolean acquired = redisTemplate.opsForValue().setIfAbsent(
                            shardKs.rebuildLockKey(),
                            lockToken,
                            Duration.ofMillis(REBUILD_LOCK_TTL_MS)
                    );
                    if (!Boolean.TRUE.equals(acquired)) {
                        throw new ConflictException("Concurrent rebuild already in progress");
                    }
                    acquiredLockShards.add(shardKs);
                }

                String shadowGen = "rb-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
                String previousGeneration = shards > 1 ? currentActiveGeneration() : null;
                long[] lastLockRenewNanos = new long[]{System.nanoTime()};
                MessageListenerContainer container = stopProjectorContainer();
                boolean cutoverSucceeded = false;

                try {
                    // Shadow keyspace rebuild: NEVER wipe the live serving leaderboard before cutover!
                    List<LeaderboardKeyspace> shadowShards = new ArrayList<>(shards);
                    if (shards == 1) {
                        shadowShards.add(keyspace.shard(0).shadow(shadowGen));
                    } else {
                        LeaderboardKeyspace genRoot = keyspace.withGeneration(shadowGen);
                        for (int s = 0; s < shards; s++) {
                            shadowShards.add(genRoot.shard(s));
                        }
                    }

                    int restoredCompanies = 0;
                    int restoredMarkers = 0;
                    Map<Integer, Long> barrierOffsets = Map.of();

                    if (snapshot != null) {
                        restoredCompanies = restoreEntriesAcrossShards(snapshot, shadowShards, lockToken, lastLockRenewNanos);
                        restoreCheckpointsAcrossShards(snapshot, shadowShards, lockToken, lastLockRenewNanos);
                        restoredMarkers += restoreDeltaMarkersAcrossShards(snapshot, shadowShards, lockToken, lastLockRenewNanos);
                        barrierOffsets = snapshot.partitionOffsets();
                    }

                    KafkaRebuildResult kafkaResult = executeKafkaRebuildToShadow(
                            snapshot,
                            barrierOffsets,
                            shadowShards,
                            lockToken,
                            lastLockRenewNanos,
                            allowDataGap
                    );
                    restoredMarkers += kafkaResult.reconstructedBarrierMarkers;

                    forceRenewRebuildLocks(acquiredLockShards, lockToken, lastLockRenewNanos);
                    if (shards == 1) {
                        swapAllShadowShardsToLive(shadowShards, lockToken, snapshot != null ? snapshot.partitionCount() : partitions);
                    } else {
                        activateGenerationPointer(keyspace.rebuildLockKey(), keyspace.activeGenerationKey(), lockToken, shadowGen);
                        if (previousGeneration != null && !previousGeneration.isBlank() && !previousGeneration.equals(shadowGen)) {
                            expireGenerationKeys(previousGeneration, generationRetentionSeconds);
                        }
                    }
                    cutoverSucceeded = true;

                    if (leaderboardService != null) {
                        leaderboardService.invalidateTopCache();
                    }

                    long totalPointsAfter = readLeaderboardTotalPoints();
                    long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    metrics.recordSnapshotRebuilt();

                    log.info("Leaderboard shadow rebuild cutover finished: snapshot={} cold={} shadowGen={} restoredCompanies={} restoredMarkers={} replayed={} applied={} totalPoints={} durationMs={}",
                            snapshot != null ? snapshot.snapshotId() : "NONE",
                            coldReplayFromKafka,
                            shadowGen,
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
                    if (!cutoverSucceeded) {
                        if (shards == 1) {
                            cleanupShadowKeys(shadowGen);
                        } else {
                            cleanupGenerationKeys(shadowGen);
                        }
                    }
                    if (container != null && !container.isRunning()) {
                        container.start();
                    }
                }
            } finally {
                for (LeaderboardKeyspace shardKs : acquiredLockShards) {
                    try {
                        redisTemplate.execute(releaseLockScript, List.of(shardKs.rebuildLockKey()), lockToken);
                    } catch (Exception ex) {
                        log.warn("Failed to release rebuild lock cleanly for {}", shardKs.rebuildLockKey(), ex);
                    }
                }
            }
        } finally {
            localRebuildInProgress.set(false);
        }
    }

    public String currentActiveGeneration() {
        var valueOps = redisTemplate.opsForValue();
        if (valueOps == null) {
            return null;
        }
        String val = valueOps.get(keyspace.activeGenerationKey());
        return (val != null && !val.isBlank()) ? val.trim() : null;
    }

    public String rollbackGeneration(String targetGeneration) {
        if (targetGeneration == null || targetGeneration.isBlank()) {
            throw new IllegalArgumentException("targetGeneration must not be blank");
        }
        String trimmed = targetGeneration.trim();
        LeaderboardKeyspace targetRoot = keyspace.withGeneration(trimmed);
        boolean foundAny = false;
        for (int s = 0; s < targetRoot.shardCount(); s++) {
            if (!scanPatternKeys(targetRoot.shard(s).scanPattern()).isEmpty()) {
                foundAny = true;
                break;
            }
        }
        if (!foundAny) {
            throw new IllegalArgumentException("Generation keys not found or already expired: " + trimmed);
        }

        String lockToken = UUID.randomUUID().toString();
        Boolean acquired = redisTemplate.opsForValue().setIfAbsent(
                keyspace.rebuildLockKey(),
                lockToken,
                Duration.ofMillis(REBUILD_LOCK_TTL_MS)
        );
        if (!Boolean.TRUE.equals(acquired)) {
            throw new ConflictException("Concurrent rebuild/rollback in progress");
        }
        try {
            activateGenerationPointer(keyspace.rebuildLockKey(), keyspace.activeGenerationKey(), lockToken, trimmed);
            if (leaderboardService != null) {
                leaderboardService.invalidateTopCache();
            }
            return trimmed;
        } finally {
            try {
                redisTemplate.execute(releaseLockScript, List.of(keyspace.rebuildLockKey()), lockToken);
            } catch (Exception ex) {
                log.warn("Failed to release rollback lock cleanly", ex);
            }
        }
    }

    private void activateGenerationPointer(String lockKey, String activeGenKey, String lockToken, String newGen) {
        Long activated = redisTemplate.execute(activateGenScript, List.of(lockKey, activeGenKey), lockToken, newGen);
        if (!Long.valueOf(1L).equals(activated)) {
            throw new IllegalStateException("Failed atomic active-generation pointer cutover to " + newGen);
        }
    }

    private void expireGenerationKeys(String oldGeneration, long retentionSec) {
        LeaderboardKeyspace oldRoot = keyspace.withGeneration(oldGeneration);
        for (int s = 0; s < oldRoot.shardCount(); s++) {
            Set<String> keys = scanPatternKeys(oldRoot.shard(s).scanPattern());
            if (keys.isEmpty()) {
                continue;
            }
            redisTemplate.executePipelined((RedisCallback<Object>) conn -> {
                for (String key : keys) {
                    conn.keyCommands().expire(key.getBytes(StandardCharsets.UTF_8), retentionSec);
                }
                return null;
            });
            log.debug("Scheduled {}s rollback retention on {} keys for old generation {}", retentionSec, keys.size(), oldGeneration);
        }
    }

    private void cleanupGenerationKeys(String generation) {
        LeaderboardKeyspace genRoot = keyspace.withGeneration(generation);
        for (int s = 0; s < genRoot.shardCount(); s++) {
            Set<String> keys = scanPatternKeys(genRoot.shard(s).scanPattern());
            if (!keys.isEmpty()) {
                try {
                    redisTemplate.delete(keys);
                } catch (Exception ex) {
                    log.warn("Failed to cleanup generation {} shard {} keys", generation, s, ex);
                }
            }
        }
    }

    private void swapAllShadowShardsToLive(
            List<LeaderboardKeyspace> shadowShards,
            String lockToken,
            int knownPartitions
    ) {
        int effectivePartitions = Math.max(partitions, knownPartitions);
        for (int s = 0; s < shadowShards.size(); s++) {
            LeaderboardKeyspace liveKs = keyspace.shard(s);
            LeaderboardKeyspace shadowKs = shadowShards.get(s);

            Set<String> oldLiveKeys = scanNonShadowLiveKeys(liveKs);
            Set<String> shadowKeys = scanPatternKeys(shadowKs.scanPattern());

            // Also ensure deterministic checkpoint keys exist in rename set if present
            Map<String, String> renamePairs = new LinkedHashMap<>();
            String shadowBoard = shadowKs.leaderboardKey();
            String liveBoard = liveKs.leaderboardKey();
            for (String shadowKey : shadowKeys) {
                if (shadowBoard.equals(shadowKey)) {
                    continue;
                }
                if (shadowKey.startsWith(shadowKs.namespace() + ":")) {
                    String suffix = shadowKey.substring(shadowKs.namespace().length());
                    String liveTarget = liveKs.namespace() + suffix;
                    renamePairs.put(shadowKey, liveTarget);
                }
            }
            for (int p = 0; p < effectivePartitions; p++) {
                String marker = deltaTopic + ":" + p;
                String sCp = shadowKs.checkpointKey(marker);
                if (shadowKeys.contains(sCp)) {
                    renamePairs.put(sCp, liveKs.checkpointKey(marker));
                }
            }

            // Exclude liveBoard (handled explicitly by KEYS[2]/KEYS[3]) and rebuildLockKey
            oldLiveKeys.remove(liveBoard);
            oldLiveKeys.remove(liveKs.rebuildLockKey());

            List<String> luaKeys = new ArrayList<>(3 + oldLiveKeys.size() + renamePairs.size() * 2);
            luaKeys.add(liveKs.rebuildLockKey());
            luaKeys.add(shadowBoard);
            luaKeys.add(liveBoard);
            luaKeys.addAll(oldLiveKeys);
            for (Map.Entry<String, String> pair : renamePairs.entrySet()) {
                luaKeys.add(pair.getKey());
                luaKeys.add(pair.getValue());
            }

            Long swapped = redisTemplate.execute(
                    swapShadowScript,
                    luaKeys,
                    lockToken,
                    Integer.toString(oldLiveKeys.size()),
                    Integer.toString(renamePairs.size())
            );
            if (!Long.valueOf(1L).equals(swapped)) {
                throw new IllegalStateException("Shadow-to-live cutover script did not return success for " + liveKs.namespace());
            }
        }
    }

    private Set<String> scanNonShadowLiveKeys(LeaderboardKeyspace liveKs) {
        Set<String> keys = scanPatternKeys(liveKs.scanPattern());
        String shadowPrefix = liveKs.namespace() + ":shadow:";
        keys.removeIf(k -> k.startsWith(shadowPrefix) || k.equals(liveKs.rebuildLockKey()));
        return keys;
    }

    private Set<String> scanPatternKeys(String pattern) {
        ScanOptions options = ScanOptions.scanOptions().match(pattern).count(1_000).build();
        Set<String> keys = new LinkedHashSet<>();
        redisTemplate.execute((RedisCallback<Void>) connection -> {
            try (Cursor<byte[]> cursor = connection.keyCommands().scan(options)) {
                while (cursor.hasNext()) {
                    keys.add(new String(cursor.next(), StandardCharsets.UTF_8));
                }
            }
            return null;
        });
        return keys;
    }

    private void cleanupShadowKeys(String shadowGen) {
        for (int s = 0; s < keyspace.shardCount(); s++) {
            LeaderboardKeyspace shadowKs = keyspace.shard(s).shadow(shadowGen);
            Set<String> keys = scanPatternKeys(shadowKs.scanPattern());
            if (keys.isEmpty()) {
                continue;
            }
            try {
                redisTemplate.delete(keys);
            } catch (Exception ex) {
                log.warn("Failed to cleanup shadow keys for {}", shadowKs.namespace(), ex);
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

    private int restoreEntriesAcrossShards(
            LeaderboardSnapshot snapshot,
            List<LeaderboardKeyspace> shadowShards,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        List<LeaderboardSnapshot.SnapshotEntry> entries = snapshot.entries();
        if (entries.isEmpty()) {
            return 0;
        }
        if (shadowShards.size() == 1) {
            return restoreEntriesToBoard(entries, shadowShards.getFirst().leaderboardKey(),
                    shadowShards.getFirst().rebuildLockKey(), lockToken, lastLockRenewNanos);
        }
        Map<Integer, List<LeaderboardSnapshot.SnapshotEntry>> byShard = new LinkedHashMap<>();
        for (LeaderboardSnapshot.SnapshotEntry entry : entries) {
            int s = keyspace.shardForCompany(entry.companyId());
            byShard.computeIfAbsent(s, ignored -> new ArrayList<>()).add(entry);
        }
        int restored = 0;
        for (Map.Entry<Integer, List<LeaderboardSnapshot.SnapshotEntry>> e : byShard.entrySet()) {
            LeaderboardKeyspace shadowKs = shadowShards.get(e.getKey());
            restored += restoreEntriesToBoard(e.getValue(), shadowKs.leaderboardKey(),
                    shadowKs.rebuildLockKey(), lockToken, lastLockRenewNanos);
        }
        return restored;
    }

    private int restoreEntriesToBoard(
            List<LeaderboardSnapshot.SnapshotEntry> entries,
            String leaderboardKey,
            String lockKey,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        byte[] leaderboardKeyBytes = leaderboardKey.getBytes(StandardCharsets.UTF_8);
        for (int pipelineStart = 0; pipelineStart < entries.size(); pipelineStart += PIPELINE_BATCH_LIMIT) {
            renewRebuildLockIfDue(lockKey, lockToken, lastLockRenewNanos);
            final int batchStart = pipelineStart;
            final int batchEnd = Math.min(entries.size(), pipelineStart + PIPELINE_BATCH_LIMIT);
            List<Object> results = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
                for (int start = batchStart; start < batchEnd; start += REDIS_SET_COMMAND_CHUNK) {
                    int end = Math.min(batchEnd, start + REDIS_SET_COMMAND_CHUNK);
                    Set<Tuple> batch = new LinkedHashSet<>(end - start);
                    for (int i = start; i < end; i++) {
                        LeaderboardSnapshot.SnapshotEntry entry = entries.get(i);
                        batch.add(Tuple.of(
                                entry.companyId().getBytes(StandardCharsets.UTF_8),
                                (double) entry.points()
                        ));
                    }
                    connection.zSetCommands().zAdd(leaderboardKeyBytes, batch);
                }
                return null;
            });
            verifyPipelineResults(results, "restoreEntries");
        }
        return entries.size();
    }

    private void restoreCheckpointsAcrossShards(
            LeaderboardSnapshot snapshot,
            List<LeaderboardKeyspace> shadowShards,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        int partCount = Math.max(partitions, snapshot.partitionCount());
        Expiration expiration = Expiration.seconds(markerTtlSeconds);
        for (int s = 0; s < shadowShards.size(); s++) {
            LeaderboardKeyspace shadowKs = shadowShards.get(s);
            List<Map.Entry<Integer, Long>> shardCheckpoints = new ArrayList<>();
            for (int p = 0; p < partCount; p++) {
                long cp = snapshot.barrierOffsetFor(s, p);
                if (cp >= 0L) {
                    shardCheckpoints.add(Map.entry(p, cp));
                }
            }
            if (shardCheckpoints.isEmpty()) {
                continue;
            }
            for (int start = 0; start < shardCheckpoints.size(); start += PIPELINE_BATCH_LIMIT) {
                renewRebuildLockIfDue(shadowKs.rebuildLockKey(), lockToken, lastLockRenewNanos);
                int end = Math.min(shardCheckpoints.size(), start + PIPELINE_BATCH_LIMIT);
                List<Map.Entry<Integer, Long>> chunk = shardCheckpoints.subList(start, end);
                List<Object> results = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
                    for (Map.Entry<Integer, Long> entry : chunk) {
                        byte[] keyBytes = shadowKs.checkpointKey(deltaTopic + ":" + entry.getKey())
                                .getBytes(StandardCharsets.UTF_8);
                        byte[] valBytes = Long.toString(entry.getValue()).getBytes(StandardCharsets.US_ASCII);
                        connection.stringCommands().set(keyBytes, valBytes, SetCondition.upsert(), expiration);
                    }
                    return null;
                });
                verifyPipelineResults(results, "restoreCheckpoints");
            }
        }
    }

    private int restoreDeltaMarkersAcrossShards(
            LeaderboardSnapshot snapshot,
            List<LeaderboardKeyspace> shadowShards,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        if (snapshot.processedDeltaIdsByDay() == null || snapshot.processedDeltaIdsByDay().isEmpty()) {
            return 0;
        }
        int total = 0;
        for (LeaderboardKeyspace shadowKs : shadowShards) {
            total += writeDeltaMarkersByDay(shadowKs, snapshot.processedDeltaIdsByDay(), lockToken, lastLockRenewNanos);
        }
        return total;
    }

    private int writeDeltaMarkersByDay(
            LeaderboardKeyspace targetKs,
            Map<Long, ? extends Collection<String>> markersByDay,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        if (markersByDay.isEmpty()) {
            return 0;
        }
        List<MarkerBatch> pendingCommands = new ArrayList<>();
        int pendingItems = 0;
        int totalWritten = 0;

        for (Map.Entry<Long, ? extends Collection<String>> entry : markersByDay.entrySet()) {
            List<String> ids = entry.getValue() instanceof List<String> list
                    ? list
                    : new ArrayList<>(entry.getValue());
            if (ids.isEmpty()) {
                continue;
            }
            byte[] keyBytes = targetKs.processedDeltaBucketKey(entry.getKey()).getBytes(StandardCharsets.UTF_8);
            for (int start = 0; start < ids.size(); start += REDIS_SET_COMMAND_CHUNK) {
                int end = Math.min(ids.size(), start + REDIS_SET_COMMAND_CHUNK);
                byte[][] members = new byte[end - start][];
                for (int i = start; i < end; i++) {
                    members[i - start] = ids.get(i).getBytes(StandardCharsets.UTF_8);
                }
                boolean isLastForDay = (end == ids.size());
                pendingCommands.add(new MarkerBatch(keyBytes, members, isLastForDay));
                pendingItems += members.length;
                totalWritten += members.length;

                if (pendingItems >= PIPELINE_BATCH_LIMIT) {
                    renewRebuildLockIfDue(targetKs.rebuildLockKey(), lockToken, lastLockRenewNanos);
                    flushMarkerChunks(pendingCommands);
                    pendingCommands.clear();
                    pendingItems = 0;
                }
            }
        }
        if (!pendingCommands.isEmpty()) {
            renewRebuildLockIfDue(targetKs.rebuildLockKey(), lockToken, lastLockRenewNanos);
            flushMarkerChunks(pendingCommands);
        }
        return totalWritten;
    }

    private void flushMarkerChunks(List<MarkerBatch> chunks) {
        List<Object> results = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            for (MarkerBatch chunk : chunks) {
                connection.setCommands().sAdd(chunk.dayKeyBytes(), chunk.memberBytes());
                if (chunk.expireAfter()) {
                    connection.keyCommands().expire(chunk.dayKeyBytes(), markerTtlSeconds);
                }
            }
            return null;
        });
        verifyPipelineResults(results, "writeDeltaMarkersByDay");
    }

    private KafkaRebuildResult executeKafkaRebuildToShadow(
            LeaderboardSnapshot snapshot,
            Map<Integer, Long> barrierOffsets,
            List<LeaderboardKeyspace> shadowShards,
            String lockToken,
            long[] lastLockRenewNanos,
            boolean allowDataGap
    ) {
        Properties props = buildKafkaBaseProperties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "leaderboard-rebuild-" + System.nanoTime());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5000);

        try (JacksonJsonSerde<CompanyRewardDelta> deltaSerde =
                     new JacksonJsonSerde<>(CompanyRewardDelta.class, jsonMapper).noTypeInfo();
             ErrorHandlingDeserializer<CompanyRewardDelta> safeValueDeserializer =
                     new ErrorHandlingDeserializer<>(deltaSerde.deserializer());
             Consumer<String, CompanyRewardDelta> consumer = createRebuildConsumer(props, safeValueDeserializer)) {
            List<PartitionInfo> infos = consumer.partitionsFor(deltaTopic);
            if (infos == null || infos.isEmpty()) {
                if (snapshot != null && barrierOffsets.values().stream().anyMatch(v -> v != null && v >= 0L) && !allowDataGap) {
                    throw new DataLossDetectedException("Delta topic " + deltaTopic + " has no partitions to validate snapshot barrier");
                }
                return new KafkaRebuildResult(0, 0L, 0);
            }
            List<TopicPartition> topicPartitions = infos.stream()
                    .map(info -> new TopicPartition(deltaTopic, info.partition()))
                    .toList();
            consumer.assign(topicPartitions);

            Map<TopicPartition, Long> beginning = consumer.beginningOffsets(topicPartitions);
            Map<TopicPartition, Long> ending = consumer.endOffsets(topicPartitions);

            verifyNoRetentionDataLoss(snapshot, topicPartitions, beginning, barrierOffsets, allowDataGap);

            int reconstructedBarrierMarkers = 0;
            if (snapshot != null && !barrierOffsets.isEmpty()) {
                reconstructedBarrierMarkers = reconstructBarrierMarkers(
                        consumer,
                        topicPartitions,
                        beginning,
                        ending,
                        snapshot,
                        barrierOffsets,
                        shadowShards,
                        lockToken,
                        lastLockRenewNanos
                );
            }

            ReplayStats suffixStats = replaySuffixAfterBarrier(
                    consumer,
                    topicPartitions,
                    beginning,
                    ending,
                    snapshot,
                    barrierOffsets,
                    shadowShards,
                    lockToken,
                    lastLockRenewNanos
            );
            return new KafkaRebuildResult(
                    reconstructedBarrierMarkers,
                    suffixStats.replayedRecords,
                    suffixStats.appliedRecords
            );
        }
    }

    private void verifyNoRetentionDataLoss(
            LeaderboardSnapshot snapshot,
            List<TopicPartition> topicPartitions,
            Map<TopicPartition, Long> beginning,
            Map<Integer, Long> barrierOffsets,
            boolean allowDataGap
    ) {
        if (allowDataGap) {
            return;
        }
        Set<Integer> presentPartitions = new LinkedHashSet<>(topicPartitions.size());
        for (TopicPartition tp : topicPartitions) {
            presentPartitions.add(tp.partition());
            long startOffset = beginning.getOrDefault(tp, 0L);
            if (snapshot == null) {
                if (startOffset > 0L) {
                    throw new DataLossDetectedException(
                            "Cold rebuild failed closed: earliest Kafka offset on " + tp + " is " + startOffset
                                    + " (> 0), indicating pruned history");
                }
            } else {
                Long barrierOffset = barrierOffsets.get(tp.partition());
                long expectedResume = (barrierOffset != null && barrierOffset >= 0L) ? barrierOffset + 1L : 0L;
                if (startOffset > expectedResume) {
                    throw new DataLossDetectedException(
                            "Snapshot rebuild failed closed: Kafka retention gap on " + tp
                                    + " (earliestOffset=" + startOffset + " > expectedNextOffset=" + expectedResume + ")");
                }
            }
        }
        if (snapshot != null) {
            for (Map.Entry<Integer, Long> entry : barrierOffsets.entrySet()) {
                if (entry.getValue() != null && entry.getValue() >= 0L && !presentPartitions.contains(entry.getKey())) {
                    throw new DataLossDetectedException(
                            "Snapshot rebuild failed closed: partition " + entry.getKey()
                                    + " from snapshot barrier is missing in topic " + deltaTopic);
                }
            }
        }
    }

    protected Consumer<String, CompanyRewardDelta> createRebuildConsumer(
            Properties props,
            Deserializer<CompanyRewardDelta> valueDeserializer
    ) {
        return new KafkaConsumer<>(props, new StringDeserializer(), valueDeserializer);
    }

    private int reconstructBarrierMarkers(
            Consumer<String, CompanyRewardDelta> consumer,
            List<TopicPartition> topicPartitions,
            Map<TopicPartition, Long> beginning,
            Map<TopicPartition, Long> ending,
            LeaderboardSnapshot snapshot,
            Map<Integer, Long> barrierOffsets,
            List<LeaderboardKeyspace> shadowShards,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        long horizonMs = snapshot.markerHorizonMs() > 0L
                ? snapshot.markerHorizonMs()
                : markerTtlSeconds * 1000L;
        long minWindowStartMs = Math.max(0L, snapshot.capturedAt().toEpochMilli() - horizonMs);
        long lookupTimestampMs = Math.max(0L, minWindowStartMs - 60_000L);
        long fallbackEpochDay = snapshot.capturedAt().getEpochSecond() / SECONDS_PER_DAY;

        int shards = shadowShards.size();
        Map<TopicPartition, Long> timeQuery = new LinkedHashMap<>();
        for (TopicPartition tp : topicPartitions) {
            long maxBarrier = maxBarrierForPartition(snapshot, shards, tp.partition(), barrierOffsets);
            long endOffset = ending.getOrDefault(tp, 0L);
            if (maxBarrier >= 0L && beginning.getOrDefault(tp, 0L) < endOffset && lookupTimestampMs > 0L) {
                timeQuery.put(tp, lookupTimestampMs);
            }
        }
        Map<TopicPartition, OffsetAndTimestamp> timeOffsets = timeQuery.isEmpty()
                ? Map.of()
                : consumer.offsetsForTimes(timeQuery);

        Map<TopicPartition, Long> barrierEndTargets = new LinkedHashMap<>();
        for (TopicPartition tp : topicPartitions) {
            long maxBarrier = maxBarrierForPartition(snapshot, shards, tp.partition(), barrierOffsets);
            if (maxBarrier < 0L) {
                continue;
            }
            long startOffset = beginning.getOrDefault(tp, 0L);
            long endOffset = ending.getOrDefault(tp, 0L);
            long targetExclusive = Math.min(endOffset, maxBarrier + 1L);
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

        Map<Integer, Map<Long, Set<String>>> markersByShardAndDay = new LinkedHashMap<>();
        int bufferedMarkers = 0;
        int totalWritten = 0;
        long idleDeadline = System.nanoTime() + rebuildIdleTimeoutNanos;
        String lockKey = shadowShards.getFirst().rebuildLockKey();

        while (!barrierEndTargets.isEmpty()) {
            renewRebuildLockIfDue(lockKey, lockToken, lastLockRenewNanos);
            ConsumerRecords<String, CompanyRewardDelta> polled = consumer.poll(Duration.ofMillis(200));
            if (polled.isEmpty()) {
                barrierEndTargets.entrySet().removeIf(entry -> consumer.position(entry.getKey()) >= entry.getValue());
                if (!barrierEndTargets.isEmpty() && System.nanoTime() >= idleDeadline) {
                    throw new IncompleteReplayException(
                            "Timed out waiting for Kafka barrier marker reconstruction on partitions: "
                                    + barrierEndTargets.keySet());
                }
                continue;
            }

            idleDeadline = System.nanoTime() + rebuildIdleTimeoutNanos;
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
                        metrics.recordDeltaInvalid();
                        log.warn("Skipping invalid/poison delta during barrier marker reconstruction at topic={} partition={} offset={}",
                                record.topic(), record.partition(), record.offset());
                        continue;
                    }
                    int shardIdx = shards <= 1 ? 0 : keyspace.shardForCompany(delta.companyId());
                    long shardBarrier = snapshot.barrierOffsetFor(shardIdx, record.partition());
                    if (shardBarrier < 0L || record.offset() > shardBarrier) {
                        continue;
                    }
                    Instant windowStart = delta.windowStart();
                    if (windowStart != null && windowStart.toEpochMilli() < minWindowStartMs) {
                        continue;
                    }
                    long epochDay = windowStart != null
                            ? windowStart.getEpochSecond() / SECONDS_PER_DAY
                            : fallbackEpochDay;
                    if (markersByShardAndDay
                            .computeIfAbsent(shardIdx, ignored -> new LinkedHashMap<>())
                            .computeIfAbsent(epochDay, ignored -> new LinkedHashSet<>())
                            .add(delta.deltaId())) {
                        bufferedMarkers++;
                        if (bufferedMarkers >= MARKER_FLUSH_THRESHOLD) {
                            totalWritten += flushMarkersAcrossShards(shadowShards, markersByShardAndDay, lockToken, lastLockRenewNanos);
                            markersByShardAndDay.clear();
                            bufferedMarkers = 0;
                        }
                    }
                }
            }
            barrierEndTargets.entrySet().removeIf(entry -> consumer.position(entry.getKey()) >= entry.getValue());
        }

        if (!markersByShardAndDay.isEmpty()) {
            totalWritten += flushMarkersAcrossShards(shadowShards, markersByShardAndDay, lockToken, lastLockRenewNanos);
            markersByShardAndDay.clear();
        }
        return totalWritten;
    }

    private int flushMarkersAcrossShards(
            List<LeaderboardKeyspace> shadowShards,
            Map<Integer, Map<Long, Set<String>>> markersByShardAndDay,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        int written = 0;
        for (Map.Entry<Integer, Map<Long, Set<String>>> entry : markersByShardAndDay.entrySet()) {
            written += writeDeltaMarkersByDay(shadowShards.get(entry.getKey()), entry.getValue(), lockToken, lastLockRenewNanos);
        }
        return written;
    }

    private static long maxBarrierForPartition(
            LeaderboardSnapshot snapshot,
            int shards,
            int partition,
            Map<Integer, Long> fallbackMinBarriers
    ) {
        long max = fallbackMinBarriers.getOrDefault(partition, -1L);
        if (snapshot != null) {
            for (int s = 0; s < shards; s++) {
                long b = snapshot.barrierOffsetFor(s, partition);
                if (b > max) {
                    max = b;
                }
            }
        }
        return max;
    }

    private ReplayStats replaySuffixAfterBarrier(
            Consumer<String, CompanyRewardDelta> consumer,
            List<TopicPartition> topicPartitions,
            Map<TopicPartition, Long> beginning,
            Map<TopicPartition, Long> ending,
            LeaderboardSnapshot snapshot,
            Map<Integer, Long> barrierOffsets,
            List<LeaderboardKeyspace> shadowShards,
            String lockToken,
            long[] lastLockRenewNanos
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

        int shards = shadowShards.size();
        List<LeaderboardApplyService> shadowApplies = new ArrayList<>(shards);
        for (LeaderboardKeyspace shadowKs : shadowShards) {
            LeaderboardApplyService custom = applyService.forKeyspace(shadowKs);
            shadowApplies.add(custom != null ? custom : applyService);
        }

        long replayed = 0L;
        int applied = 0;
        long idleDeadline = System.nanoTime() + rebuildIdleTimeoutNanos;
        String lockKey = shadowShards.getFirst().rebuildLockKey();

        while (!pendingTargets.isEmpty()) {
            renewRebuildLockIfDue(lockKey, lockToken, lastLockRenewNanos);
            ConsumerRecords<String, CompanyRewardDelta> polled = consumer.poll(Duration.ofMillis(200));
            if (polled.isEmpty()) {
                pendingTargets.entrySet().removeIf(entry -> consumer.position(entry.getKey()) >= entry.getValue());
                if (!pendingTargets.isEmpty() && System.nanoTime() >= idleDeadline) {
                    throw new IncompleteReplayException(
                            "Timed out waiting for Kafka suffix replay on partitions: "
                                    + pendingTargets.keySet());
                }
                continue;
            }

            idleDeadline = System.nanoTime() + rebuildIdleTimeoutNanos;
            for (TopicPartition tp : polled.partitions()) {
                Long targetEnd = pendingTargets.get(tp);
                if (targetEnd == null) {
                    continue;
                }
                List<ConsumerRecord<String, CompanyRewardDelta>> partitionRecords = polled.records(tp);
                List<ConsumerRecord<String, CompanyRewardDelta>> bounded = new ArrayList<>(partitionRecords.size());
                for (ConsumerRecord<String, CompanyRewardDelta> record : partitionRecords) {
                    if (record.offset() >= targetEnd) {
                        continue;
                    }
                    if (!EventValidation.isValidDelta(record.value())) {
                        metrics.recordDeltaInvalid();
                        log.warn("Skipping invalid/poison delta during Kafka suffix replay at topic={} partition={} offset={}",
                                record.topic(), record.partition(), record.offset());
                        continue;
                    }
                    bounded.add(record);
                }
                if (!bounded.isEmpty()) {
                    replayed += bounded.size();
                    String markerId = deltaTopic + ":" + tp.partition();
                    if (shards == 1) {
                        applied += shadowApplies.getFirst().applyPartitionBatchWithLock(bounded, markerId, lockToken);
                    } else {
                        Map<Integer, List<ConsumerRecord<String, CompanyRewardDelta>>> byShard = new LinkedHashMap<>();
                        for (ConsumerRecord<String, CompanyRewardDelta> r : bounded) {
                            int s = keyspace.shardForCompany(r.value().companyId());
                            long shardBarrier = snapshot != null
                                    ? snapshot.barrierOffsetFor(s, tp.partition())
                                    : barrierOffsets.getOrDefault(tp.partition(), -1L);
                            if (shardBarrier >= 0L && r.offset() <= shardBarrier) {
                                // Already reflected in shard s's snapshot score; skip double-application.
                                continue;
                            }
                            byShard.computeIfAbsent(s, ignored -> new ArrayList<>()).add(r);
                        }
                        for (Map.Entry<Integer, List<ConsumerRecord<String, CompanyRewardDelta>>> e : byShard.entrySet()) {
                            applied += shadowApplies.get(e.getKey()).applyPartitionBatchWithLock(e.getValue(), markerId, lockToken);
                        }
                    }
                }
            }
            pendingTargets.entrySet().removeIf(entry -> consumer.position(entry.getKey()) >= entry.getValue());
        }
        if (!pendingTargets.isEmpty()) {
            throw new IncompleteReplayException("Suffix replay exited with remaining partitions: " + pendingTargets.keySet());
        }
        return new ReplayStats(replayed, applied);
    }

    private void renewRebuildLockIfDue(String lockKey, String lockToken, long[] lastLockRenewNanos) {
        long nowNanos = System.nanoTime();
        if ((nowNanos - lastLockRenewNanos[0]) < lockRenewIntervalNanos) {
            return;
        }
        renewSingleLock(lockKey, lockToken);
        lastLockRenewNanos[0] = nowNanos;
    }

    private void forceRenewRebuildLocks(
            List<LeaderboardKeyspace> lockShards,
            String lockToken,
            long[] lastLockRenewNanos
    ) {
        for (LeaderboardKeyspace shardKs : lockShards) {
            renewSingleLock(shardKs.rebuildLockKey(), lockToken);
        }
        lastLockRenewNanos[0] = System.nanoTime();
    }

    private void renewSingleLock(String lockKey, String lockToken) {
        Long renewed = redisTemplate.execute(
                extendLockScript,
                List.of(lockKey),
                lockToken,
                Long.toString(REBUILD_LOCK_TTL_MS)
        );
        if (!Long.valueOf(1L).equals(renewed)) {
            throw new IllegalStateException("Lost distributed rebuild lock ownership during leaderboard rebuild");
        }
    }

    private Properties buildKafkaBaseProperties() {
        Properties props = new Properties();
        props.putAll(KafkaSecurityConfigHelper.consumerProperties(kafkaConnectionDetails, kafkaProperties));
        List<String> servers = kafkaConnectionDetails != null ? kafkaConnectionDetails.getBootstrapServers() : List.of();
        if (servers != null && !servers.isEmpty()) {
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", servers));
        }
        return props;
    }

    private Map<String, Object> buildAdminProperties() {
        Map<String, Object> adminProps = new HashMap<>(
                KafkaSecurityConfigHelper.adminProperties(kafkaConnectionDetails, kafkaProperties));
        List<String> servers = kafkaConnectionDetails != null ? kafkaConnectionDetails.getBootstrapServers() : List.of();
        if (servers != null && !servers.isEmpty()) {
            adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", servers));
        }
        adminProps.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000);
        return adminProps;
    }

    protected int resolveActualPartitionCount() {
        if (kafkaConnectionDetails == null) {
            return 0;
        }
        List<String> servers = kafkaConnectionDetails.getBootstrapServers();
        if (servers == null || servers.isEmpty()) {
            return 0;
        }
        try (AdminClient admin = AdminClient.create(buildAdminProperties())) {
            Map<String, TopicDescription> described =
                    admin.describeTopics(List.of(deltaTopic)).allTopicNames().get(3, TimeUnit.SECONDS);
            TopicDescription desc = described.get(deltaTopic);
            return desc != null ? desc.partitions().size() : 0;
        } catch (Exception ex) {
            log.debug("Could not inspect topic partition count for {}", deltaTopic, ex);
            return 0;
        }
    }

    protected Map<Integer, Long> fetchCommittedOffsets() {
        if (consumerGroupId == null || consumerGroupId.isBlank() || kafkaConnectionDetails == null) {
            return Map.of();
        }
        List<String> servers = kafkaConnectionDetails.getBootstrapServers();
        if (servers == null || servers.isEmpty()) {
            return Map.of();
        }
        try (AdminClient admin = AdminClient.create(buildAdminProperties())) {
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(consumerGroupId).partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS);
            Map<Integer, Long> offsetsByPartition = new TreeMap<>();
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
                TopicPartition tp = entry.getKey();
                if (!deltaTopic.equals(tp.topic()) || entry.getValue() == null) {
                    continue;
                }
                long nextToConsume = entry.getValue().offset();
                if (nextToConsume > 0L) {
                    offsetsByPartition.put(tp.partition(), nextToConsume - 1L);
                }
            }
            return offsetsByPartition;
        } catch (Exception ex) {
            log.debug("Could not inspect committed consumer group offsets for idle partitions", ex);
            return Map.of();
        }
    }

    private long readLeaderboardTotalPoints() {
        long grandTotal = 0L;
        String activeGen = currentActiveGeneration();
        LeaderboardKeyspace root = (activeGen != null && !activeGen.isBlank())
                ? keyspace.withGeneration(activeGen)
                : keyspace;
        for (int s = 0; s < root.shardCount(); s++) {
            byte[] keyBytes = root.shard(s).leaderboardKey().getBytes(StandardCharsets.UTF_8);
            ScanOptions scanOptions = ScanOptions.scanOptions().count(1_000).build();
            Long total = redisTemplate.execute((RedisCallback<Long>) connection -> {
                long sum = 0L;
                try (Cursor<Tuple> cursor = connection.zSetCommands().zScan(keyBytes, scanOptions)) {
                    while (cursor.hasNext()) {
                        Tuple tuple = cursor.next();
                        if (tuple.getScore() != null) {
                            sum += Math.round(tuple.getScore());
                        }
                    }
                }
                return sum;
            });
            if (total != null) {
                grandTotal += total;
            }
        }
        return grandTotal;
    }

    private static void verifyPipelineResults(List<Object> results, String operation) {
        if (results == null) {
            return;
        }
        for (Object item : results) {
            if (item instanceof Throwable error) {
                throw new IllegalStateException("Snapshot Redis pipeline failed during " + operation, error);
            }
        }
    }

    private record MarkerBatch(byte[] dayKeyBytes, byte[][] memberBytes, boolean expireAfter) {
    }

    private record KafkaRebuildResult(int reconstructedBarrierMarkers, long replayedRecords, int appliedRecords) {
    }

    private record ReplayStats(long replayedRecords, int appliedRecords) {
    }
}
