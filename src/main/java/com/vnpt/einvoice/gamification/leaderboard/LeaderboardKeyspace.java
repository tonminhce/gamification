package com.vnpt.einvoice.gamification.leaderboard;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Single authoritative Redis Cluster hash-tagged keyspace definition for the leaderboard,
 * delta batch recovery markers, projector checkpoints, processed-delta buckets, shadow rebuild
 * namespaces, and distributed rebuild locks.
 *
 * <p>All derived keys within a shard share a single {@code {hashtag}} so multi-key Lua scripts
 * ({@code apply_delta_batch.lua}, {@code CAPTURE_LUA}, and {@code SWAP_SHADOW_TO_LIVE_LUA})
 * always target one Redis Cluster slot, while {@code app.leaderboard.shards > 1} distributes
 * companies deterministically across multiple Redis Cluster slots/nodes.
 */
@Component
public final class LeaderboardKeyspace {

    public static final String DEFAULT_NAMESPACE = "einv:{leaderboard}";
    public static final int REDIS_CLUSTER_SLOTS = 16_384;

    private final String namespace;
    private final String leaderboardKey;
    private final String processedDeltaSetPrefix;
    private final String rebuildLockKeyOverride;
    private final String activeGenerationKeyOverride;
    private final int shardCount;

    public LeaderboardKeyspace(
            String namespace,
            String configuredLeaderboardKey,
            String configuredProcessedDeltaPrefix
    ) {
        this(namespace, configuredLeaderboardKey, configuredProcessedDeltaPrefix, 1, null, null);
    }

    @Autowired
    public LeaderboardKeyspace(
            @Value("${app.leaderboard.namespace:" + DEFAULT_NAMESPACE + "}") String namespace,
            @Value("${app.leaderboard.key:}") String configuredLeaderboardKey,
            @Value("${app.leaderboard.processed-delta-set:}") String configuredProcessedDeltaPrefix,
            @Value("${app.leaderboard.shards:1}") int shardCount
    ) {
        this(namespace, configuredLeaderboardKey, configuredProcessedDeltaPrefix, shardCount, null, null);
    }

    private LeaderboardKeyspace(
            String namespace,
            String configuredLeaderboardKey,
            String configuredProcessedDeltaPrefix,
            int shardCount,
            String rebuildLockKeyOverride,
            String activeGenerationKeyOverride
    ) {
        String baseNs = normalize(namespace, DEFAULT_NAMESPACE);
        String resolvedLeaderboard = (configuredLeaderboardKey != null && !configuredLeaderboardKey.isBlank())
                ? configuredLeaderboardKey.trim()
                : baseNs + ":board";
        String resolvedNamespace = baseNs;
        if (DEFAULT_NAMESPACE.equals(baseNs) && !resolvedLeaderboard.equals(DEFAULT_NAMESPACE + ":board")) {
            resolvedNamespace = inferNamespace(resolvedLeaderboard);
        }
        String resolvedProcessedPrefix = (configuredProcessedDeltaPrefix != null && !configuredProcessedDeltaPrefix.isBlank())
                ? configuredProcessedDeltaPrefix.trim()
                : resolvedNamespace + ":processed-deltas";

        this.namespace = resolvedNamespace;
        this.leaderboardKey = resolvedLeaderboard;
        this.processedDeltaSetPrefix = resolvedProcessedPrefix;
        this.shardCount = Math.max(1, shardCount);
        this.rebuildLockKeyOverride = rebuildLockKeyOverride;
        this.activeGenerationKeyOverride = activeGenerationKeyOverride;
    }

    public static LeaderboardKeyspace defaultKeyspace() {
        return fromNamespace(DEFAULT_NAMESPACE);
    }

    public static LeaderboardKeyspace fromNamespace(String namespace) {
        String ns = normalize(namespace, DEFAULT_NAMESPACE);
        return new LeaderboardKeyspace(ns, ns + ":board", ns + ":processed-deltas", 1, null, null);
    }

    public static LeaderboardKeyspace fromKeys(String leaderboardKey, String processedDeltaSetPrefix) {
        String lb = normalize(leaderboardKey, DEFAULT_NAMESPACE + ":board");
        String ns = inferNamespace(lb);
        String pds = normalize(processedDeltaSetPrefix, ns + ":processed-deltas");
        return new LeaderboardKeyspace(ns, lb, pds, 1, null, null);
    }

    public int shardCount() {
        return shardCount;
    }

    public int shardForCompany(String companyId) {
        if (shardCount <= 1 || companyId == null || companyId.isEmpty()) {
            return 0;
        }
        long hash = 0x811C9DC5L;
        for (int i = 0; i < companyId.length(); i++) {
            hash ^= companyId.charAt(i);
            hash = (hash * 0x01000193L) & 0xFFFFFFFFL;
        }
        return (int) (hash % shardCount);
    }

    public LeaderboardKeyspace shard(int shardIndex) {
        if (shardCount <= 1 || shardIndex == 0 && DEFAULT_NAMESPACE.equals(namespace) && shardCount == 1) {
            return this;
        }
        if (shardIndex < 0 || shardIndex >= shardCount) {
            throw new IllegalArgumentException("Shard index out of range: " + shardIndex + " for shardCount=" + shardCount);
        }
        String shardNs = shardNamespace(namespace, shardIndex);
        int genIdx = shardNs.indexOf(":gen:");
        String shardLockOverride = genIdx > 0
                ? shardNs.substring(0, genIdx) + ":rebuild-lock"
                : null;
        return new LeaderboardKeyspace(
                shardNs,
                shardNs + ":board",
                shardNs + ":processed-deltas",
                1,
                shardLockOverride,
                activeGenerationKey()
        );
    }

    /**
     * Returns a generation-scoped keyspace under {@code :gen:<generation>} preserving the shared
     * root {@code activeGenerationKey()} pointer and per-shard Redis Cluster hash tags so ALL
     * shards publish a rebuild atomically in a single pointer write.
     */
    public LeaderboardKeyspace withGeneration(String generation) {
        if (generation == null || generation.isBlank() || "default".equals(generation.trim())) {
            return this;
        }
        String rootNs = rootNamespace(namespace);
        String genNs = rootNs + ":gen:" + generation.trim();
        return new LeaderboardKeyspace(
                genNs,
                genNs + ":board",
                genNs + ":processed-deltas",
                shardCount,
                rootNs + ":rebuild-lock",
                activeGenerationKey()
        );
    }

    public String activeGenerationKey() {
        return activeGenerationKeyOverride != null
                ? activeGenerationKeyOverride
                : rootNamespace(namespace) + ":active-gen";
    }

    /**
     * Returns an isolated shadow keyspace inside the SAME Redis Cluster hash tag ({@code {leaderboard}})
     * so atomic {@code RENAME}/{@code UNLINK} cutover executes in one Lua script without cross-slot errors,
     * while preserving the shared live {@code rebuildLockKey()} for fencing.
     */
    public LeaderboardKeyspace shadow(String shadowGeneration) {
        if (shadowGeneration == null || shadowGeneration.isBlank()) {
            throw new IllegalArgumentException("shadowGeneration must not be blank");
        }
        String shadowNs = namespace + ":shadow:" + shadowGeneration.trim();
        return new LeaderboardKeyspace(
                shadowNs,
                shadowNs + ":board",
                shadowNs + ":processed-deltas",
                1,
                rebuildLockKey(),
                activeGenerationKey()
        );
    }

    public String namespace() {
        return namespace;
    }

    public String leaderboardKey() {
        return leaderboardKey;
    }

    public String processedDeltaSetPrefix() {
        return processedDeltaSetPrefix;
    }

    public String processedDeltaBucketKey(long epochDay) {
        return processedDeltaSetPrefix + ":" + epochDay;
    }

    public String deltaBatchKey(String markerId) {
        return namespace + ":delta-batch:" + markerId;
    }

    public String checkpointKey(String markerId) {
        return namespace + ":projector-checkpoint:" + markerId;
    }

    public String rebuildLockKey() {
        return rebuildLockKeyOverride != null ? rebuildLockKeyOverride : namespace + ":rebuild-lock";
    }

    public String scanPattern() {
        return namespace + ":*";
    }

    public String shadowWildcardPattern() {
        return namespace + ":shadow:*";
    }

    /**
     * Computes the exact Redis Cluster hash slot {@code 0..16383} using CRC16-CCITT (0x1021)
     * and the standard {@code {hashtag}} substring rule.
     */
    public static int hashSlot(String key) {
        if (key == null || key.isEmpty()) {
            return 0;
        }
        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        int start = -1;
        for (int i = 0; i < bytes.length; i++) {
            if (bytes[i] == '{') {
                start = i;
                break;
            }
        }
        if (start >= 0) {
            int end = -1;
            for (int i = start + 1; i < bytes.length; i++) {
                if (bytes[i] == '}') {
                    end = i;
                    break;
                }
            }
            if (end > start + 1) {
                return crc16(bytes, start + 1, end) & (REDIS_CLUSTER_SLOTS - 1);
            }
        }
        return crc16(bytes, 0, bytes.length) & (REDIS_CLUSTER_SLOTS - 1);
    }

    private static String shardNamespace(String baseNamespace, int shardIndex) {
        int open = baseNamespace.indexOf('{');
        int close = open >= 0 ? baseNamespace.indexOf('}', open + 1) : -1;
        if (open >= 0 && close > open + 1) {
            return baseNamespace.substring(0, close) + "-" + shardIndex + baseNamespace.substring(close);
        }
        return baseNamespace + ":{shard-" + shardIndex + "}";
    }

    private static int crc16(byte[] data, int from, int to) {
        int crc = 0;
        for (int i = from; i < to; i++) {
            crc ^= (data[i] & 0xFF) << 8;
            for (int bit = 0; bit < 8; bit++) {
                if ((crc & 0x8000) != 0) {
                    crc = ((crc << 1) ^ 0x1021) & 0xFFFF;
                } else {
                    crc = (crc << 1) & 0xFFFF;
                }
            }
        }
        return crc;
    }

    private static String inferNamespace(String leaderboardKey) {
        if (leaderboardKey.endsWith(":board")) {
            return leaderboardKey.substring(0, leaderboardKey.length() - ":board".length());
        }
        int open = leaderboardKey.indexOf('{');
        int close = open >= 0 ? leaderboardKey.indexOf('}', open + 1) : -1;
        if (open >= 0 && close > open + 1) {
            return leaderboardKey.substring(0, close + 1);
        }
        int lastColon = leaderboardKey.lastIndexOf(':');
        return lastColon > 0 ? leaderboardKey.substring(0, lastColon) : leaderboardKey;
    }

    private static String rootNamespace(String ns) {
        int genIdx = ns.indexOf(":gen:");
        if (genIdx > 0) {
            return ns.substring(0, genIdx);
        }
        int shadowIdx = ns.indexOf(":shadow:");
        return shadowIdx > 0 ? ns.substring(0, shadowIdx) : ns;
    }

    private static String normalize(String value, String fallback) {
        return (value == null || value.isBlank()) ? fallback : value.trim();
    }
}
