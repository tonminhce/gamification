package com.vnpt.einvoice.gamification.leaderboard;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Single authoritative Redis Cluster hash-tagged keyspace definition for the leaderboard,
 * delta batch recovery markers, projector checkpoints, processed-delta buckets, and rebuild locks.
 *
 * <p>All derived keys share the {@code {leaderboard}} hash tag so multi-key Lua scripts
 * ({@code apply_delta_batch.lua} and {@code CAPTURE_LUA}) always target a single Redis Cluster slot.
 */
@Component
public final class LeaderboardKeyspace {

    public static final String DEFAULT_NAMESPACE = "einv:{leaderboard}";
    public static final int REDIS_CLUSTER_SLOTS = 16_384;

    private final String namespace;
    private final String leaderboardKey;
    private final String processedDeltaSetPrefix;

    @Autowired
    public LeaderboardKeyspace(
            @Value("${app.leaderboard.namespace:" + DEFAULT_NAMESPACE + "}") String namespace,
            @Value("${app.leaderboard.key:}") String configuredLeaderboardKey,
            @Value("${app.leaderboard.processed-delta-set:}") String configuredProcessedDeltaPrefix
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
    }

    public static LeaderboardKeyspace defaultKeyspace() {
        return fromNamespace(DEFAULT_NAMESPACE);
    }

    public static LeaderboardKeyspace fromNamespace(String namespace) {
        String ns = normalize(namespace, DEFAULT_NAMESPACE);
        return new LeaderboardKeyspace(ns, ns + ":board", ns + ":processed-deltas");
    }

    public static LeaderboardKeyspace fromKeys(String leaderboardKey, String processedDeltaSetPrefix) {
        String lb = normalize(leaderboardKey, DEFAULT_NAMESPACE + ":board");
        String ns = inferNamespace(lb);
        String pds = normalize(processedDeltaSetPrefix, ns + ":processed-deltas");
        return new LeaderboardKeyspace(ns, lb, pds);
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
        return namespace + ":rebuild-lock";
    }

    public String scanPattern() {
        return namespace + ":*";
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

    private static String normalize(String value, String fallback) {
        return (value == null || value.isBlank()) ? fallback : value.trim();
    }
}
