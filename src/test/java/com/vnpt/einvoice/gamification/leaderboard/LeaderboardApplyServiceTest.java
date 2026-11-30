package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Instant;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class LeaderboardApplyServiceTest {

    @Test
    void rejectsNullOrInvalidDeltasAndBlankMarkerBeforeCallingRedis() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        LeaderboardApplyService service = new LeaderboardApplyService(
                redisTemplate,
                LeaderboardKeyspace.defaultKeyspace(),
                604_800L,
                500,
                RewardMetrics.noop()
        );
        Instant now = Instant.now();

        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(Collections.singletonList((CompanyRewardDelta) null), "p0"));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(new CompanyRewardDelta(null, "CO-1", 10, now, now, 1)), "p0"));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(new CompanyRewardDelta("   ", "CO-1", 10, now, now, 1)), "p0"));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(new CompanyRewardDelta("D-1", null, 10, now, now, 1)), "p0"));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(new CompanyRewardDelta("D-1", "CO$BAD", 10, now, now, 1)), "p0"));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(new CompanyRewardDelta("D-1", "CO-1", 0, now, now, 1)), "p0"));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(new CompanyRewardDelta("D-1", "CO-1", 10, now, now, 99)), "p0"));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyDeltas(List.of(new CompanyRewardDelta("D-1", "CO-1", 10, now, now, 1)), " "));
        assertThrows(IllegalArgumentException.class,
                () -> service.applyPartitionBatch(
                        List.of(new ConsumerRecord<>("company-reward-deltas", 0, 1L, "CO-1",
                                new CompanyRewardDelta("D-1", null, 10, now, now, 1))),
                        "company-reward-deltas:0"));

        verifyNoInteractions(redisTemplate);
    }

    @Test
    @SuppressWarnings("unchecked")
    void appliesValidDeltaWhenScriptSucceeds() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        when(redisTemplate.execute(any(RedisCallback.class)))
                .thenReturn("sha-1")
                .thenReturn(1L);

        LeaderboardApplyService service = new LeaderboardApplyService(
                redisTemplate,
                LeaderboardKeyspace.defaultKeyspace(),
                604_800L,
                500,
                RewardMetrics.noop()
        );
        Instant now = Instant.now();
        int applied = service.applyDeltas(
                List.of(new CompanyRewardDelta("D-OK", "CO-OK", 10, now, now.plusMillis(500), 1)),
                "p0"
        );
        assertEquals(1, applied);
    }
}
