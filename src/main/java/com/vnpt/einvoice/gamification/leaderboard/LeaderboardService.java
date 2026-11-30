package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.api.CompanySummaryResponse;
import com.vnpt.einvoice.gamification.api.DiscountResponse;
import com.vnpt.einvoice.gamification.api.LeaderboardEntry;
import com.vnpt.einvoice.gamification.api.LeaderboardResponse;
import com.vnpt.einvoice.gamification.api.PointsResponse;
import com.vnpt.einvoice.gamification.api.RankResponse;
import com.vnpt.einvoice.gamification.ledger.AuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.zset.Tuple;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class LeaderboardService {

    public static final String SOURCE_AUTHORITATIVE_LEDGER = "AUTHORITATIVE_LEDGER";
    public static final String SOURCE_REDIS_PROJECTION = "REDIS_PROJECTION";

    private static final int CACHED_TOP_LIMIT = 100;
    private static final long DEFAULT_STALE_MAX_MS = 5_000L;

    public record DiscountDecision(DiscountResponse response, String balanceSource) {
    }

    private final StringRedisTemplate redisTemplate;
    private final DiscountService discountService;
    private final LeaderboardKeyspace keyspace;
    private final AuthoritativeRewardLedger authoritativeLedger;
    private final boolean authoritativeDiscountEnabled;
    private final long topCacheTtlNanos;
    private final long staleMaxNanos;
    private final RewardMetrics metrics;
    private final DefaultRedisScript<List<?>> rankAndScoreScript;
    private final TopCacheSlot topSnapshot = new TopCacheSlot();

    public LeaderboardService(
            StringRedisTemplate redisTemplate,
            DiscountService discountService,
            String leaderboardKey
    ) {
        this(redisTemplate, discountService, leaderboardKey, 0L, DEFAULT_STALE_MAX_MS, RewardMetrics.noop());
    }

    public LeaderboardService(
            StringRedisTemplate redisTemplate,
            DiscountService discountService,
            String leaderboardKey,
            long topCacheTtlMs
    ) {
        this(redisTemplate, discountService, leaderboardKey, topCacheTtlMs, DEFAULT_STALE_MAX_MS, RewardMetrics.noop());
    }

    public LeaderboardService(
            StringRedisTemplate redisTemplate,
            DiscountService discountService,
            String leaderboardKey,
            long topCacheTtlMs,
            long staleMaxMs
    ) {
        this(redisTemplate, discountService, leaderboardKey, topCacheTtlMs, staleMaxMs, RewardMetrics.noop());
    }

    public LeaderboardService(
            StringRedisTemplate redisTemplate,
            DiscountService discountService,
            String leaderboardKey,
            long topCacheTtlMs,
            long staleMaxMs,
            RewardMetrics metrics
    ) {
        this(
                redisTemplate,
                discountService,
                LeaderboardKeyspace.fromKeys(leaderboardKey, null),
                AuthoritativeRewardLedger.noop(),
                false,
                topCacheTtlMs,
                staleMaxMs,
                metrics
        );
    }

    @Autowired
    public LeaderboardService(
            StringRedisTemplate redisTemplate,
            DiscountService discountService,
            LeaderboardKeyspace keyspace,
            @Autowired(required = false) AuthoritativeRewardLedger authoritativeLedger,
            @Value("${app.ledger.authoritative-discount-enabled:false}") boolean authoritativeDiscountEnabled,
            @Value("${app.leaderboard.top-cache-ttl-ms:50}") long topCacheTtlMs,
            @Value("${app.leaderboard.stale-max-ms:5000}") long staleMaxMs,
            RewardMetrics metrics
    ) {
        this.redisTemplate = redisTemplate;
        this.discountService = discountService;
        this.keyspace = keyspace;
        this.authoritativeLedger = authoritativeLedger != null ? authoritativeLedger : AuthoritativeRewardLedger.noop();
        this.authoritativeDiscountEnabled = authoritativeDiscountEnabled && this.authoritativeLedger.isEnabled();
        this.topCacheTtlNanos = Math.max(0L, topCacheTtlMs) * 1_000_000L;
        this.staleMaxNanos = Math.max(this.topCacheTtlNanos, Math.max(0L, staleMaxMs) * 1_000_000L);
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        this.rankAndScoreScript = new DefaultRedisScript<>();
        this.rankAndScoreScript.setLocation(new ClassPathResource("scripts/rank_and_score.lua"));
        this.rankAndScoreScript.setResultType(rawListResultClass());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Class<List<?>> rawListResultClass() {
        return (Class<List<?>>) (Class) List.class;
    }

    public void invalidateTopCache() {
        topSnapshot.snapshot = null;
    }

    public LeaderboardResponse top(int limit) {
        long startNanos = System.nanoTime();
        try {
            if (topCacheTtlNanos <= 0L || limit > CACHED_TOP_LIMIT) {
                return loadTop(limit);
            }

            long now = System.nanoTime();
            CachedTop current = topSnapshot.snapshot;
            if (current != null) {
                long ageNanos = now - current.loadedAtNanos();
                if (ageNanos < topCacheTtlNanos) {
                    return slice(current.response(), limit);
                }
                if (ageNanos < staleMaxNanos) {
                    // Asynchronous single-flight stale-while-revalidate keeps caller read P95 sub-millisecond
                    // under heavy Redis write load instead of blocking an unlucky request thread every 50ms.
                    if (topSnapshot.refreshing.compareAndSet(false, true)) {
                        Thread.startVirtualThread(() -> {
                            try {
                                LeaderboardResponse fresh = loadTop(CACHED_TOP_LIMIT);
                                topSnapshot.snapshot = new CachedTop(fresh, System.nanoTime());
                            } catch (Exception ignored) {
                                // Keep serving bounded-stale snapshot until next refresh or staleMaxNanos bypass.
                            } finally {
                                topSnapshot.refreshing.set(false);
                            }
                        });
                    }
                    return slice(current.response(), limit);
                }

                // Beyond staleMaxNanos: first contender refreshes top-100 synchronously; while that refresh
                // is in flight, a single bypass caller fetches the exact requested limit directly from Redis.
                if (topSnapshot.refreshing.compareAndSet(false, true)) {
                    try {
                        LeaderboardResponse fresh = loadTop(CACHED_TOP_LIMIT);
                        topSnapshot.snapshot = new CachedTop(fresh, System.nanoTime());
                        return slice(fresh, limit);
                    } finally {
                        topSnapshot.refreshing.set(false);
                    }
                }
                if (topSnapshot.staleBypassRefreshing.compareAndSet(false, true)) {
                    try {
                        LeaderboardResponse fresh = loadTop(limit);
                        if (limit >= CACHED_TOP_LIMIT) {
                            topSnapshot.snapshot = new CachedTop(fresh, System.nanoTime());
                        }
                        return fresh;
                    } finally {
                        topSnapshot.staleBypassRefreshing.set(false);
                    }
                }
                return slice(current.response(), limit);
            }

            // Cold-start synchronization prevents a Redis stampede before the first snapshot exists.
            synchronized (topSnapshot.initLock) {
                current = topSnapshot.snapshot;
                if (current == null) {
                    LeaderboardResponse fresh = loadTop(CACHED_TOP_LIMIT);
                    topSnapshot.snapshot = new CachedTop(fresh, System.nanoTime());
                    return slice(fresh, limit);
                }
                return slice(current.response(), limit);
            }
        } finally {
            metrics.recordLeaderboardRead(System.nanoTime() - startNanos);
        }
    }

    private LeaderboardResponse slice(LeaderboardResponse fullTop, int limit) {
        List<LeaderboardEntry> all = fullTop.entries();
        if (all.size() <= limit) {
            return fullTop.limit() == limit ? fullTop : new LeaderboardResponse(limit, all);
        }
        return new LeaderboardResponse(limit, all.subList(0, limit));
    }

    private LeaderboardResponse loadTop(int limit) {
        if (keyspace.shardCount() <= 1) {
            Set<ZSetOperations.TypedTuple<String>> tuples = redisTemplate.opsForZSet()
                    .reverseRangeWithScores(keyspace.leaderboardKey(), 0, limit - 1);
            if (tuples == null || tuples.isEmpty()) {
                return new LeaderboardResponse(limit, List.of());
            }
            return rankTuples(limit, tuples);
        }

        int shards = keyspace.shardCount();
        List<Object> rawShardResults = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            for (int s = 0; s < shards; s++) {
                byte[] boardKey = keyspace.shard(s).leaderboardKey().getBytes(StandardCharsets.UTF_8);
                connection.zSetCommands().zRevRangeWithScores(boardKey, 0, limit - 1);
            }
            return null;
        });

        List<CompanyScore> merged = new ArrayList<>();
        for (Object item : rawShardResults) {
            if (item instanceof Set<?> tupleSet) {
                for (Object entry : tupleSet) {
                    if (entry instanceof Tuple tuple && tuple.getValue() != null) {
                        double score = tuple.getScore() != null ? tuple.getScore() : 0.0;
                        merged.add(new CompanyScore(new String(tuple.getValue(), StandardCharsets.UTF_8), score));
                    } else if (entry instanceof ZSetOperations.TypedTuple<?> typed && typed.getValue() != null) {
                        double score = typed.getScore() != null ? typed.getScore() : 0.0;
                        merged.add(new CompanyScore(typed.getValue().toString(), score));
                    }
                }
            }
        }
        if (merged.isEmpty()) {
            return new LeaderboardResponse(limit, List.of());
        }
        merged.sort(Comparator.comparingDouble(CompanyScore::score).reversed()
                .thenComparing(CompanyScore::companyId));
        if (merged.size() > limit) {
            merged = merged.subList(0, limit);
        }

        List<LeaderboardEntry> entries = new ArrayList<>(merged.size());
        long position = 0;
        long rank = 0;
        double previousScore = 0.0;
        boolean hasPrevious = false;
        for (CompanyScore item : merged) {
            position++;
            if (!hasPrevious || item.score() != previousScore) {
                rank = position;
                hasPrevious = true;
            }
            entries.add(new LeaderboardEntry(rank, item.companyId(), Math.round(item.score())));
            previousScore = item.score();
        }
        return new LeaderboardResponse(limit, entries);
    }

    private LeaderboardResponse rankTuples(int limit, Set<ZSetOperations.TypedTuple<String>> tuples) {
        List<LeaderboardEntry> entries = new ArrayList<>(tuples.size());
        long position = 0;
        long rank = 0;
        double previousScore = 0.0;
        boolean hasPrevious = false;
        for (ZSetOperations.TypedTuple<String> tuple : tuples) {
            position++;
            Double rawScore = tuple.getScore();
            double score = rawScore != null ? rawScore : 0.0;
            if (!hasPrevious || score != previousScore) {
                rank = position;
                hasPrevious = true;
            }
            entries.add(new LeaderboardEntry(rank, tuple.getValue(), Math.round(score)));
            previousScore = score;
        }
        return new LeaderboardResponse(limit, entries);
    }

    public PointsResponse points(String companyId) {
        long startNanos = System.nanoTime();
        try {
            String boardKey = boardKeyForCompany(companyId);
            Double score = redisTemplate.opsForZSet().score(boardKey, companyId);
            return new PointsResponse(companyId, score == null ? 0L : Math.round(score));
        } finally {
            metrics.recordLeaderboardRead(System.nanoTime() - startNanos);
        }
    }

    public RankResponse rank(String companyId) {
        long startNanos = System.nanoTime();
        try {
            ScoreAndRank result = fetchScoreAndRank(companyId);
            return new RankResponse(companyId, result != null ? result.rank() : null);
        } finally {
            metrics.recordLeaderboardRead(System.nanoTime() - startNanos);
        }
    }

    public DiscountResponse discount(String companyId) {
        return discountWithSource(companyId).response();
    }

    public DiscountDecision discountWithSource(String companyId) {
        long startNanos = System.nanoTime();
        try {
            if (authoritativeDiscountEnabled && authoritativeLedger.isEnabled()) {
                long settledPoints = authoritativeLedger.getBalance(companyId).settledPoints();
                return new DiscountDecision(
                        new DiscountResponse(companyId, settledPoints, discountService.discountPercent(settledPoints)),
                        SOURCE_AUTHORITATIVE_LEDGER
                );
            }
            String boardKey = boardKeyForCompany(companyId);
            Double score = redisTemplate.opsForZSet().score(boardKey, companyId);
            long points = score == null ? 0L : Math.round(score);
            return new DiscountDecision(
                    new DiscountResponse(companyId, points, discountService.discountPercent(points)),
                    SOURCE_REDIS_PROJECTION
            );
        } finally {
            metrics.recordLeaderboardRead(System.nanoTime() - startNanos);
        }
    }

    public CompanySettlementResponse settlement(String companyId, int auditLimit) {
        long startNanos = System.nanoTime();
        try {
            if (authoritativeLedger.isEnabled()) {
                AuthoritativeRewardLedger.AuthoritativeBalance balance = authoritativeLedger.getBalance(companyId);
                long settled = balance.settledPoints();
                List<CompanySettlementResponse.SettlementAuditEntry> entries =
                        authoritativeLedger.getRecentAuditEntries(companyId, Math.max(1, auditLimit));
                return new CompanySettlementResponse(
                        companyId,
                        settled,
                        discountService.discountPercent(settled),
                        SOURCE_AUTHORITATIVE_LEDGER,
                        balance.updatedAt() != null ? balance.updatedAt() : Instant.now(),
                        entries
                );
            }
            String boardKey = boardKeyForCompany(companyId);
            Double score = redisTemplate.opsForZSet().score(boardKey, companyId);
            long points = score == null ? 0L : Math.round(score);
            return new CompanySettlementResponse(
                    companyId,
                    points,
                    discountService.discountPercent(points),
                    SOURCE_REDIS_PROJECTION,
                    Instant.now(),
                    List.of()
            );
        } finally {
            metrics.recordLeaderboardRead(System.nanoTime() - startNanos);
        }
    }

    public CompanySummaryResponse summary(String companyId) {
        long startNanos = System.nanoTime();
        try {
            ScoreAndRank result = fetchScoreAndRank(companyId);
            long points = result != null ? result.points() : 0L;
            Long rank = result != null ? result.rank() : null;
            if (authoritativeDiscountEnabled && authoritativeLedger.isEnabled()) {
                points = authoritativeLedger.getBalance(companyId).settledPoints();
            }
            return new CompanySummaryResponse(
                    companyId,
                    points,
                    rank,
                    discountService.discountPercent(points)
            );
        } finally {
            metrics.recordLeaderboardRead(System.nanoTime() - startNanos);
        }
    }

    private ScoreAndRank fetchScoreAndRank(String companyId) {
        if (keyspace.shardCount() <= 1) {
            List<?> raw = redisTemplate.execute(rankAndScoreScript, List.of(keyspace.leaderboardKey()), companyId);
            if (raw == null || raw.size() < 2) {
                return null;
            }
            long points = Math.round(Double.parseDouble(raw.get(0).toString()));
            long higherScores = Long.parseLong(raw.get(1).toString());
            return new ScoreAndRank(points, higherScores + 1);
        }

        String owningBoard = boardKeyForCompany(companyId);
        Double rawScore = redisTemplate.opsForZSet().score(owningBoard, companyId);
        if (rawScore == null) {
            return null;
        }
        double score = rawScore;
        int shards = keyspace.shardCount();
        org.springframework.data.domain.Range<Double> exclusiveAbove =
                org.springframework.data.domain.Range.from(org.springframework.data.domain.Range.Bound.exclusive(score))
                        .to(org.springframework.data.domain.Range.Bound.unbounded());
        List<Object> counts = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            for (int s = 0; s < shards; s++) {
                byte[] boardKey = keyspace.shard(s).leaderboardKey().getBytes(StandardCharsets.UTF_8);
                connection.zSetCommands().zCount(boardKey, exclusiveAbove);
            }
            return null;
        });
        long totalHigher = 0L;
        for (Object count : counts) {
            if (count instanceof Number num) {
                totalHigher += num.longValue();
            }
        }
        return new ScoreAndRank(Math.round(score), totalHigher + 1L);
    }

    private String boardKeyForCompany(String companyId) {
        if (keyspace.shardCount() <= 1) {
            return keyspace.leaderboardKey();
        }
        return keyspace.shard(keyspace.shardForCompany(companyId)).leaderboardKey();
    }

    private record CompanyScore(String companyId, double score) {
    }

    private record ScoreAndRank(long points, long rank) {
    }

    private record CachedTop(LeaderboardResponse response, long loadedAtNanos) {
    }

    private static final class TopCacheSlot {
        volatile CachedTop snapshot;
        final AtomicBoolean refreshing = new AtomicBoolean(false);
        final AtomicBoolean staleBypassRefreshing = new AtomicBoolean(false);
        final Object initLock = new Object();
    }
}
