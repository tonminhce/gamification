package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Applies idempotent company reward delta batches to Redis using an atomic Lua script
 * with cluster-safe rebuild-lock fencing, per-partition PENDING recovery, partition offset
 * checkpointing, bounded sub-batch chunking, daily-bucketed TTL processed-delta Sets, and
 * optional multi-shard fan-out across {@link LeaderboardKeyspace#shardCount()} Redis slots.
 */
@Service
public class LeaderboardApplyService {

    public static final int DEFAULT_MAX_LUA_BATCH_DELTAS = 500;

    private static final StringRedisSerializer SERIALIZER = StringRedisSerializer.UTF_8;
    private static final long SECONDS_PER_DAY = 86_400L;
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] ZERO_BYTES = new byte[]{'0'};
    private static final byte[] MINUS_ONE_BYTES = new byte[]{'-', '1'};
    private static final byte[] MIN_LONG_BYTES = Long.toString(Long.MIN_VALUE).getBytes(StandardCharsets.US_ASCII);
    private static final byte[][] CACHED_BUCKET_INDICES = buildBucketIndexCache(8);

    private final StringRedisTemplate redisTemplate;
    private final LeaderboardKeyspace keyspace;
    private final byte[] script;
    private final byte[] markerTtlBytes;
    private final long markerTtlSeconds;
    private final int maxLuaBatchDeltas;
    private final RewardMetrics metrics;
    private volatile String scriptSha;

    public LeaderboardApplyService(
            StringRedisTemplate redisTemplate,
            String leaderboardKey,
            String processedDeltaSet,
            long markerTtlSeconds
    ) {
        this(redisTemplate, leaderboardKey, processedDeltaSet, markerTtlSeconds, RewardMetrics.noop());
    }

    public LeaderboardApplyService(
            StringRedisTemplate redisTemplate,
            String leaderboardKey,
            String processedDeltaSet,
            long markerTtlSeconds,
            RewardMetrics metrics
    ) {
        this(
                redisTemplate,
                LeaderboardKeyspace.fromKeys(leaderboardKey, processedDeltaSet),
                markerTtlSeconds,
                DEFAULT_MAX_LUA_BATCH_DELTAS,
                metrics
        );
    }

    @Autowired
    public LeaderboardApplyService(
            StringRedisTemplate redisTemplate,
            LeaderboardKeyspace keyspace,
            @Value("${app.reward.batch-marker-ttl-seconds:604800}") long markerTtlSeconds,
            @Value("${app.reward.max-lua-batch-deltas:500}") int maxLuaBatchDeltas,
            RewardMetrics metrics
    ) {
        this.redisTemplate = redisTemplate;
        this.keyspace = keyspace;
        this.markerTtlSeconds = Math.max(1L, markerTtlSeconds);
        this.markerTtlBytes = encodeAsciiLong(this.markerTtlSeconds);
        this.maxLuaBatchDeltas = Math.max(1, maxLuaBatchDeltas);
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();

        DefaultRedisScript<Long> redisScript = new DefaultRedisScript<>();
        redisScript.setLocation(new ClassPathResource("scripts/apply_delta_batch.lua"));
        redisScript.setResultType(Long.class);
        this.script = redisScript.getScriptAsString().getBytes(StandardCharsets.UTF_8);
    }

    public LeaderboardApplyService forKeyspace(LeaderboardKeyspace targetKeyspace) {
        return new LeaderboardApplyService(redisTemplate, targetKeyspace, markerTtlSeconds, maxLuaBatchDeltas, metrics);
    }

    public int applyDeltas(List<CompanyRewardDelta> deltas, String markerId) {
        if (deltas.isEmpty()) {
            return 0;
        }
        LeaderboardKeyspace targetRoot = resolveTargetRootKeyspace();
        if (targetRoot.shardCount() <= 1) {
            int totalApplied = 0;
            for (int start = 0; start < deltas.size(); start += maxLuaBatchDeltas) {
                List<CompanyRewardDelta> chunk = deltas.subList(start, Math.min(deltas.size(), start + maxLuaBatchDeltas));
                totalApplied += applyInternal(targetRoot, chunk.size(), chunk, null, markerId, -1L, "");
            }
            return totalApplied;
        }

        Map<Integer, List<CompanyRewardDelta>> byShard = new LinkedHashMap<>();
        for (CompanyRewardDelta delta : deltas) {
            if (!EventValidation.isValidDelta(delta)) {
                throw new IllegalArgumentException("Invalid CompanyRewardDelta in sharded batch");
            }
            int shard = targetRoot.shardForCompany(delta.companyId());
            byShard.computeIfAbsent(shard, ignored -> new ArrayList<>()).add(delta);
        }
        int totalApplied = 0;
        for (Map.Entry<Integer, List<CompanyRewardDelta>> entry : byShard.entrySet()) {
            LeaderboardKeyspace shardKs = targetRoot.shard(entry.getKey());
            List<CompanyRewardDelta> shardDeltas = entry.getValue();
            for (int start = 0; start < shardDeltas.size(); start += maxLuaBatchDeltas) {
                List<CompanyRewardDelta> chunk = shardDeltas.subList(start, Math.min(shardDeltas.size(), start + maxLuaBatchDeltas));
                totalApplied += applyInternal(shardKs, chunk.size(), chunk, null, markerId, -1L, "");
            }
        }
        return totalApplied;
    }

    public int applyPartitionBatch(
            List<ConsumerRecord<String, CompanyRewardDelta>> records,
            String markerId
    ) {
        return applyPartitionBatchWithLock(records, markerId, "");
    }

    public int applyPartitionBatchWithLock(
            List<ConsumerRecord<String, CompanyRewardDelta>> records,
            String markerId,
            String lockToken
    ) {
        if (records.isEmpty()) {
            return 0;
        }
        LeaderboardKeyspace targetRoot = resolveTargetRootKeyspace();
        String effectiveToken = lockToken != null ? lockToken : "";
        if (targetRoot.shardCount() <= 1) {
            return applyChunkedToKeyspace(targetRoot, records, markerId, effectiveToken);
        }

        Map<Integer, List<ConsumerRecord<String, CompanyRewardDelta>>> byShard = new LinkedHashMap<>();
        for (ConsumerRecord<String, CompanyRewardDelta> record : records) {
            CompanyRewardDelta delta = record.value();
            if (!EventValidation.isValidDelta(delta)) {
                throw new IllegalArgumentException("Invalid CompanyRewardDelta in sharded batch");
            }
            int shard = targetRoot.shardForCompany(delta.companyId());
            byShard.computeIfAbsent(shard, ignored -> new ArrayList<>()).add(record);
        }

        int totalApplied = 0;
        for (Map.Entry<Integer, List<ConsumerRecord<String, CompanyRewardDelta>>> entry : byShard.entrySet()) {
            LeaderboardKeyspace shardKs = targetRoot.shard(entry.getKey());
            totalApplied += applyChunkedToKeyspace(shardKs, entry.getValue(), markerId, effectiveToken);
        }
        return totalApplied;
    }

    private LeaderboardKeyspace resolveTargetRootKeyspace() {
        if (keyspace.shardCount() <= 1
                || keyspace.namespace().contains(":gen:")
                || keyspace.namespace().contains(":shadow:")) {
            return keyspace;
        }
        var valueOps = redisTemplate.opsForValue();
        if (valueOps == null) {
            return keyspace;
        }
        String activeGen = valueOps.get(keyspace.activeGenerationKey());
        return (activeGen != null && !activeGen.isBlank()) ? keyspace.withGeneration(activeGen) : keyspace;
    }

    private int applyChunkedToKeyspace(
            LeaderboardKeyspace targetKs,
            List<ConsumerRecord<String, CompanyRewardDelta>> records,
            String markerId,
            String effectiveToken
    ) {
        int totalApplied = 0;
        for (int start = 0; start < records.size(); start += maxLuaBatchDeltas) {
            List<ConsumerRecord<String, CompanyRewardDelta>> chunk =
                    records.subList(start, Math.min(records.size(), start + maxLuaBatchDeltas));
            long maxOffset = -1L;
            for (ConsumerRecord<String, CompanyRewardDelta> record : chunk) {
                if (record.offset() > maxOffset) {
                    maxOffset = record.offset();
                }
            }
            totalApplied += applyInternal(targetKs, chunk.size(), null, chunk, markerId, maxOffset, effectiveToken);
        }
        return totalApplied;
    }

    public List<String> scriptKeysForMarker(String markerId, List<Long> epochDays) {
        List<String> keys = new ArrayList<>(4 + epochDays.size());
        keys.add(keyspace.leaderboardKey());
        keys.add(keyspace.deltaBatchKey(markerId));
        keys.add(keyspace.checkpointKey(markerId));
        keys.add(keyspace.rebuildLockKey());
        for (long day : epochDays) {
            keys.add(keyspace.processedDeltaBucketKey(day));
        }
        return keys;
    }

    private int applyInternal(
            LeaderboardKeyspace targetKs,
            int count,
            List<CompanyRewardDelta> directDeltas,
            List<ConsumerRecord<String, CompanyRewardDelta>> records,
            String markerId,
            long batchMaxOffset,
            String lockToken
    ) {
        if (markerId == null || markerId.isBlank()) {
            throw new IllegalArgumentException("markerId must not be blank");
        }
        long startNanos = System.nanoTime();
        long fallbackDay = Instant.now().getEpochSecond() / SECONDS_PER_DAY;

        Map<Long, Integer> bucketIndexByDay = new LinkedHashMap<>(2);
        List<byte[]> bucketKeys = new ArrayList<>(2);
        int[] bucketIndices = new int[count];
        int validCount = 0;

        for (int i = 0; i < count; i++) {
            CompanyRewardDelta delta = directDeltas != null ? directDeltas.get(i) : records.get(i).value();
            if (!EventValidation.isValidDelta(delta)) {
                throw new IllegalArgumentException("Invalid CompanyRewardDelta at batch index " + i);
            }
            Instant windowStart = delta.windowStart();
            long epochDay = windowStart != null ? windowStart.getEpochSecond() / SECONDS_PER_DAY : fallbackDay;
            Integer existingIdx = bucketIndexByDay.get(epochDay);
            int bucketIdx;
            if (existingIdx != null) {
                bucketIdx = existingIdx;
            } else {
                bucketKeys.add(SERIALIZER.serialize(targetKs.processedDeltaBucketKey(epochDay)));
                bucketIdx = bucketKeys.size();
                bucketIndexByDay.put(epochDay, bucketIdx);
            }
            bucketIndices[validCount++] = bucketIdx;
        }

        if (validCount == 0) {
            return 0;
        }

        int fixedKeyCount = 4 + bucketKeys.size();
        byte[][] keysAndArgs = buildKeysAndArgs(
                targetKs,
                fixedKeyCount,
                bucketKeys,
                markerId,
                batchMaxOffset,
                lockToken,
                directDeltas,
                records,
                bucketIndices
        );

        int applied = executeWithNoscriptRetry(fixedKeyCount, keysAndArgs);
        metrics.recordProjectorBatch(validCount, applied, System.nanoTime() - startNanos);
        return applied;
    }

    private byte[][] buildKeysAndArgs(
            LeaderboardKeyspace targetKs,
            int fixedKeyCount,
            List<byte[]> bucketKeys,
            String markerId,
            long batchMaxOffset,
            String lockToken,
            List<CompanyRewardDelta> directDeltas,
            List<ConsumerRecord<String, CompanyRewardDelta>> records,
            int[] bucketIndices
    ) {
        int total = directDeltas != null ? directDeltas.size() : records.size();
        int validCount = bucketIndices.length;
        int argCount = 4 + validCount * 5;
        byte[][] keysAndArgs = new byte[fixedKeyCount + argCount][];

        int pos = 0;
        keysAndArgs[pos++] = SERIALIZER.serialize(targetKs.leaderboardKey());
        keysAndArgs[pos++] = SERIALIZER.serialize(targetKs.deltaBatchKey(markerId));
        keysAndArgs[pos++] = SERIALIZER.serialize(targetKs.checkpointKey(markerId));
        keysAndArgs[pos++] = SERIALIZER.serialize(targetKs.rebuildLockKey());
        for (byte[] bucketKey : bucketKeys) {
            keysAndArgs[pos++] = bucketKey;
        }

        keysAndArgs[pos++] = markerTtlBytes;
        keysAndArgs[pos++] = bucketIndexBytes(bucketKeys.size());
        keysAndArgs[pos++] = encodeAsciiLong(batchMaxOffset);
        keysAndArgs[pos++] = (lockToken == null || lockToken.isEmpty()) ? EMPTY_BYTES : SERIALIZER.serialize(lockToken);

        int idxPos = 0;
        for (int i = 0; i < total; i++) {
            long offset;
            CompanyRewardDelta delta;
            if (directDeltas != null) {
                offset = -1L;
                delta = directDeltas.get(i);
            } else {
                ConsumerRecord<String, CompanyRewardDelta> record = records.get(i);
                offset = record.offset();
                delta = record.value();
            }
            if (delta == null) {
                continue;
            }
            keysAndArgs[pos++] = encodeAsciiLong(offset);
            keysAndArgs[pos++] = SERIALIZER.serialize(delta.deltaId());
            keysAndArgs[pos++] = SERIALIZER.serialize(delta.companyId());
            keysAndArgs[pos++] = encodeAsciiLong(delta.deltaPoints());
            keysAndArgs[pos++] = bucketIndexBytes(bucketIndices[idxPos++]);
        }
        return keysAndArgs;
    }

    private int executeWithNoscriptRetry(int keyCount, byte[][] keysAndArgs) {
        try {
            return execute(keyCount, keysAndArgs, scriptSha());
        } catch (DataAccessException ex) {
            Throwable cause = ex.getMostSpecificCause();
            if (cause.getMessage() == null || !cause.getMessage().contains("NOSCRIPT")) {
                throw ex;
            }
            scriptSha = null;
            return execute(keyCount, keysAndArgs, scriptSha());
        }
    }

    private int execute(int keyCount, byte[][] keysAndArguments, String sha) {
        Long applied = redisTemplate.execute((RedisCallback<Long>) connection ->
                connection.scriptingCommands().evalSha(
                        sha,
                        ReturnType.INTEGER,
                        keyCount,
                        keysAndArguments
                ));
        if (applied == null) {
            throw new IllegalStateException("Leaderboard delta script returned no result");
        }
        return applied.intValue();
    }

    private String scriptSha() {
        String sha = scriptSha;
        if (sha == null) {
            synchronized (this) {
                sha = scriptSha;
                if (sha == null) {
                    sha = redisTemplate.execute((RedisCallback<String>) connection ->
                            connection.scriptingCommands().scriptLoad(script)
                    );
                    if (sha == null) {
                        throw new IllegalStateException("Redis returned no script SHA");
                    }
                    scriptSha = sha;
                }
            }
        }
        return sha;
    }

    public static byte[] encodeAsciiLong(long value) {
        if (value == 0L) {
            return ZERO_BYTES;
        }
        if (value == -1L) {
            return MINUS_ONE_BYTES;
        }
        if (value == Long.MIN_VALUE) {
            return MIN_LONG_BYTES;
        }
        boolean negative = value < 0L;
        long abs = negative ? -value : value;
        int digits = 0;
        long probe = abs;
        while (probe > 0L) {
            digits++;
            probe /= 10L;
        }
        int len = negative ? digits + 1 : digits;
        byte[] bytes = new byte[len];
        int idx = len - 1;
        while (abs > 0L) {
            bytes[idx--] = (byte) ('0' + (abs % 10L));
            abs /= 10L;
        }
        if (negative) {
            bytes[0] = '-';
        }
        return bytes;
    }

    private static byte[] bucketIndexBytes(int index) {
        if (index >= 1 && index < CACHED_BUCKET_INDICES.length) {
            return CACHED_BUCKET_INDICES[index];
        }
        return encodeAsciiLong(index);
    }

    private static byte[][] buildBucketIndexCache(int maxCached) {
        byte[][] cache = new byte[maxCached + 1][];
        for (int i = 1; i <= maxCached; i++) {
            cache[i] = encodeAsciiLong(i);
        }
        return cache;
    }
}
