package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.snapshot.LeaderboardSnapshotService;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

class LeaderboardKeyspaceTest {

    @Test
    void crc16CcittMatchesRedisClusterSpecification() {
        // Canonical Redis Cluster CRC16-CCITT test vector: "123456789" -> 0x31C3, slot = 0x31C3 & 0x3FFF = 12739
        assertEquals(12_739, LeaderboardKeyspace.hashSlot("123456789"));
        assertEquals(LeaderboardKeyspace.hashSlot("leaderboard"), LeaderboardKeyspace.hashSlot("einv:{leaderboard}:board"));
        assertEquals(LeaderboardKeyspace.hashSlot("tag"), LeaderboardKeyspace.hashSlot("a{tag}b{other}"));
    }

    @Test
    void allKeysPassedToApplyLuaAndCaptureLuaShareSingleRedisClusterSlot() {
        LeaderboardKeyspace keyspace = LeaderboardKeyspace.defaultKeyspace();
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);

        LeaderboardApplyService applyService = new LeaderboardApplyService(
                redisTemplate,
                keyspace,
                604_800L,
                500,
                com.vnpt.einvoice.gamification.metrics.RewardMetrics.noop()
        );
        LeaderboardSnapshotService snapshotService = new LeaderboardSnapshotService(
                redisTemplate,
                applyService,
                keyspace,
                null,
                null,
                null,
                com.vnpt.einvoice.gamification.metrics.RewardMetrics.noop(),
                "company-reward-deltas",
                "einvoice-gamification",
                12,
                604_800L,
                "./target/test-snapshots"
        );

        List<String> applyKeys = applyService.scriptKeysForMarker(
                "company-reward-deltas:0",
                List.of(20_780L, 20_781L, 20_782L)
        );
        List<String> captureKeys = snapshotService.captureScriptKeys();

        int expectedSlot = LeaderboardKeyspace.hashSlot(keyspace.leaderboardKey());
        Set<Integer> observedSlots = new HashSet<>();
        for (String key : applyKeys) {
            observedSlots.add(LeaderboardKeyspace.hashSlot(key));
        }
        for (String key : captureKeys) {
            observedSlots.add(LeaderboardKeyspace.hashSlot(key));
        }
        observedSlots.add(LeaderboardKeyspace.hashSlot(keyspace.rebuildLockKey()));

        assertEquals(Set.of(expectedSlot), observedSlots);
    }

    @Test
    void encodeAsciiLongHandlesBoundaryValuesWithoutAllocatingStrings() {
        long[] values = {0L, -1L, 1L, 42L, -42L, 1_000_000L, Long.MAX_VALUE, Long.MIN_VALUE};
        for (long value : values) {
            assertArrayEquals(
                    Long.toString(value).getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                    LeaderboardApplyService.encodeAsciiLong(value)
            );
        }
    }
}
