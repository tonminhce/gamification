package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.api.LeaderboardResponse;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisZSetCommands;
import org.springframework.data.redis.connection.zset.Tuple;
import org.springframework.data.redis.core.DefaultTypedTuple;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ShardedLeaderboardTest {

    @Test
    void distributesShardsAcrossDistinctClusterHashSlotsWhileKeepingPerShardSlotConsistent() {
        LeaderboardKeyspace sharded = new LeaderboardKeyspace("einv:{leaderboard}", "", "", 4);
        assertEquals(4, sharded.shardCount());

        Set<Integer> shardSlots = new HashSet<>();
        for (int s = 0; s < 4; s++) {
            LeaderboardKeyspace ks = sharded.shard(s);
            int boardSlot = LeaderboardKeyspace.hashSlot(ks.leaderboardKey());
            assertEquals(boardSlot, LeaderboardKeyspace.hashSlot(ks.checkpointKey("company-reward-deltas:0")));
            assertEquals(boardSlot, LeaderboardKeyspace.hashSlot(ks.processedDeltaBucketKey(20_000L)));
            assertEquals(boardSlot, LeaderboardKeyspace.hashSlot(ks.rebuildLockKey()));
            shardSlots.add(boardSlot);
        }
        assertEquals(4, shardSlots.size());

        Set<Integer> companyShards = new HashSet<>();
        for (int i = 0; i < 40; i++) {
            companyShards.add(sharded.shardForCompany("CO-" + i));
        }
        assertEquals(4, companyShards.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void scatterGatherTopAndRankMergeAcrossMultipleShards() {
        LeaderboardKeyspace sharded = new LeaderboardKeyspace("einv:{leaderboard}", "", "", 2);
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);
        when(redisTemplate.opsForZSet()).thenReturn(zSetOps);

        Set<Tuple> shard0Top = new LinkedHashSet<>(List.of(
                Tuple.of("CO-A".getBytes(StandardCharsets.UTF_8), 300.0),
                Tuple.of("CO-C".getBytes(StandardCharsets.UTF_8), 100.0)
        ));
        Set<Tuple> shard1Top = new LinkedHashSet<>(List.of(
                Tuple.of("CO-B".getBytes(StandardCharsets.UTF_8), 300.0),
                Tuple.of("CO-D".getBytes(StandardCharsets.UTF_8), 50.0)
        ));

        when(redisTemplate.executePipelined(any(RedisCallback.class)))
                .thenReturn(List.<Object>of(shard0Top, shard1Top))
                .thenReturn(List.<Object>of(1L, 1L));

        LeaderboardService service = new LeaderboardService(
                redisTemplate, new DiscountService(), sharded, null, false, 0L, 5_000L, RewardMetrics.noop());

        LeaderboardResponse top = service.top(3);
        assertEquals(3, top.entries().size());
        assertEquals(1L, top.entries().get(0).rank());
        assertEquals(1L, top.entries().get(1).rank());
        assertEquals(3L, top.entries().get(2).rank());
        assertEquals("CO-C", top.entries().get(2).companyId());

        int ownerShard = sharded.shardForCompany("CO-C");
        when(zSetOps.score(sharded.shard(ownerShard).leaderboardKey(), "CO-C")).thenReturn(100.0);
        assertEquals(3L, service.rank("CO-C").rank());
    }

    @Test
    @SuppressWarnings("unchecked")
    void asyncStaleWhileRevalidateServesImmediatelyWithoutBlockingCallerOnSlowRedis() throws Exception {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);
        when(redisTemplate.opsForZSet()).thenReturn(zSetOps);

        Set<ZSetOperations.TypedTuple<String>> initial = Set.of(new DefaultTypedTuple<>("CO-1", 100.0));
        Set<ZSetOperations.TypedTuple<String>> updated = Set.of(new DefaultTypedTuple<>("CO-1", 250.0));
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch allowRefreshFinish = new CountDownLatch(1);

        when(zSetOps.reverseRangeWithScores("einv:{leaderboard}:board", 0, 99))
                .thenReturn(initial)
                .thenAnswer(inv -> {
                    refreshStarted.countDown();
                    allowRefreshFinish.await(5, TimeUnit.SECONDS);
                    return updated;
                });

        LeaderboardService service = new LeaderboardService(
                redisTemplate, new DiscountService(), LeaderboardKeyspace.defaultKeyspace(), null, false, 20L, 5_000L, RewardMetrics.noop());

        assertEquals(100L, service.top(10).entries().getFirst().points());
        Thread.sleep(35L); // past 20ms TTL, well under 5000ms staleMaxMs

        long t0 = System.nanoTime();
        LeaderboardResponse nonBlocking = service.top(10);
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        assertEquals(100L, nonBlocking.entries().getFirst().points());
        assertTrue(elapsedMs < 100L, "Async SWR should return immediately without blocking on slow Redis");
        assertTrue(refreshStarted.await(2, TimeUnit.SECONDS));

        allowRefreshFinish.countDown();
        Thread.sleep(30L);
        assertEquals(250L, service.top(10).entries().getFirst().points());
    }
}
