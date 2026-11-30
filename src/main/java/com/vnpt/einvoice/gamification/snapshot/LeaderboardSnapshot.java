package com.vnpt.einvoice.gamification.snapshot;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record LeaderboardSnapshot(
        String snapshotId,
        Instant capturedAt,
        String leaderboardKey,
        String deltaTopic,
        int partitionCount,
        Map<Integer, Long> partitionOffsets,
        List<SnapshotEntry> entries,
        long totalPoints,
        Map<Long, List<String>> processedDeltaIdsByDay,
        long markerHorizonMs,
        Map<Integer, Map<Integer, Long>> shardPartitionOffsets,
        String activeGeneration
) {

    public LeaderboardSnapshot(
            String snapshotId,
            Instant capturedAt,
            String leaderboardKey,
            String deltaTopic,
            int partitionCount,
            Map<Integer, Long> partitionOffsets,
            List<SnapshotEntry> entries,
            long totalPoints,
            Map<Long, List<String>> processedDeltaIdsByDay
    ) {
        this(
                snapshotId,
                capturedAt,
                leaderboardKey,
                deltaTopic,
                partitionCount,
                partitionOffsets,
                entries,
                totalPoints,
                processedDeltaIdsByDay,
                0L,
                Map.of(),
                null
        );
    }

    public LeaderboardSnapshot(
            String snapshotId,
            Instant capturedAt,
            String leaderboardKey,
            String deltaTopic,
            int partitionCount,
            Map<Integer, Long> partitionOffsets,
            List<SnapshotEntry> entries,
            long totalPoints,
            Map<Long, List<String>> processedDeltaIdsByDay,
            long markerHorizonMs
    ) {
        this(
                snapshotId,
                capturedAt,
                leaderboardKey,
                deltaTopic,
                partitionCount,
                partitionOffsets,
                entries,
                totalPoints,
                processedDeltaIdsByDay,
                markerHorizonMs,
                Map.of(),
                null
        );
    }

    public long barrierOffsetFor(int shardIndex, int partition) {
        if (shardPartitionOffsets != null) {
            Map<Integer, Long> shardMap = shardPartitionOffsets.get(shardIndex);
            if (shardMap != null && shardMap.containsKey(partition)) {
                Long val = shardMap.get(partition);
                if (val != null) {
                    return val;
                }
            }
        }
        return partitionOffsets != null ? partitionOffsets.getOrDefault(partition, -1L) : -1L;
    }

    public SnapshotMetadata metadata() {
        return new SnapshotMetadata(
                snapshotId,
                capturedAt,
                deltaTopic,
                partitionCount,
                partitionOffsets,
                entries.size(),
                totalPoints
        );
    }

    public record SnapshotEntry(String companyId, long points) {
    }

    public record SnapshotMetadata(
            String snapshotId,
            Instant capturedAt,
            String deltaTopic,
            int partitionCount,
            Map<Integer, Long> partitionOffsets,
            int companyCount,
            long totalPoints
    ) {
    }

    public record RebuildReport(
            String snapshotId,
            boolean coldReplayFromKafka,
            int restoredCompanies,
            int restoredDeltaMarkers,
            long replayedKafkaRecords,
            int appliedKafkaRecords,
            long totalPointsAfterRebuild,
            long durationMs
    ) {
    }
}
