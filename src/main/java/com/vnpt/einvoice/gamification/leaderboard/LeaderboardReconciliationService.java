package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.ledger.AuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * Periodic and on-demand reconciler enforcing {@code Reward Ledger = business truth} by comparing
 * authoritative balances in {@link AuthoritativeRewardLedger} against Redis leaderboard projections
 * across the active generation and repairing drifted Redis scores.
 */
@Service
@ConditionalOnProperty(name = "app.ledger.authoritative-enabled", havingValue = "true")
public class LeaderboardReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(LeaderboardReconciliationService.class);

    public record ReconciliationReport(
            Instant completedAt,
            int checkedCompanies,
            int driftedCompanies,
            int repairedCompanies,
            long totalAbsDriftPoints
    ) {
    }

    private final AuthoritativeRewardLedger authoritativeLedger;
    private final StringRedisTemplate redisTemplate;
    private final LeaderboardKeyspace keyspace;
    private final LeaderboardService leaderboardService;
    private final RewardMetrics metrics;
    private final boolean scheduledEnabled;
    private final boolean autoRepairDefault;
    private final int pageSize;

    @Autowired
    public LeaderboardReconciliationService(
            AuthoritativeRewardLedger authoritativeLedger,
            StringRedisTemplate redisTemplate,
            LeaderboardKeyspace keyspace,
            @Autowired(required = false) LeaderboardService leaderboardService,
            RewardMetrics metrics,
            @Value("${app.reconciliation.enabled:false}") boolean scheduledEnabled,
            @Value("${app.reconciliation.auto-repair:true}") boolean autoRepairDefault,
            @Value("${app.reconciliation.page-size:1000}") int pageSize
    ) {
        this.authoritativeLedger = authoritativeLedger;
        this.redisTemplate = redisTemplate;
        this.keyspace = keyspace;
        this.leaderboardService = leaderboardService;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        this.scheduledEnabled = scheduledEnabled;
        this.autoRepairDefault = autoRepairDefault;
        this.pageSize = Math.max(10, pageSize);
    }

    @Scheduled(fixedDelayString = "${app.reconciliation.interval-ms:60000}")
    public void scheduledReconcile() {
        if (!scheduledEnabled || !authoritativeLedger.isEnabled()) {
            return;
        }
        reconcile(autoRepairDefault);
    }

    public ReconciliationReport reconcile(boolean autoRepair) {
        if (!authoritativeLedger.isEnabled()) {
            return new ReconciliationReport(Instant.now(), 0, 0, 0, 0L);
        }
        LeaderboardKeyspace activeRoot = resolveActiveRoot();
        int checked = 0;
        int drifted = 0;
        int repaired = 0;
        long totalAbsDrift = 0L;
        int offset = 0;

        while (true) {
            List<AuthoritativeRewardLedger.AuthoritativeBalance> page =
                    authoritativeLedger.listBalances(offset, pageSize);
            if (page.isEmpty()) {
                break;
            }
            for (AuthoritativeRewardLedger.AuthoritativeBalance authBalance : page) {
                checked++;
                String companyId = authBalance.companyId();
                String boardKey = activeRoot.shardCount() <= 1
                        ? activeRoot.leaderboardKey()
                        : activeRoot.shard(activeRoot.shardForCompany(companyId)).leaderboardKey();
                Double redisScore = redisTemplate.opsForZSet().score(boardKey, companyId);
                long projectionPoints = redisScore != null ? Math.round(redisScore) : 0L;
                long diff = authBalance.settledPoints() - projectionPoints;
                if (diff != 0L) {
                    drifted++;
                    totalAbsDrift += Math.abs(diff);
                    if (autoRepair) {
                        redisTemplate.opsForZSet().add(boardKey, companyId, (double) authBalance.settledPoints());
                        repaired++;
                    }
                }
            }
            if (page.size() < pageSize) {
                break;
            }
            offset += page.size();
        }

        if (repaired > 0 && leaderboardService != null) {
            leaderboardService.invalidateTopCache();
        }
        metrics.recordReconciliationRun(drifted, repaired);
        if (drifted > 0) {
            log.warn("Leaderboard reconciliation detected drift across {} companies (repaired={} absDrift={})",
                    drifted, repaired, totalAbsDrift);
        }
        return new ReconciliationReport(Instant.now(), checked, drifted, repaired, totalAbsDrift);
    }

    private LeaderboardKeyspace resolveActiveRoot() {
        if (keyspace.shardCount() <= 1) {
            return keyspace;
        }
        var valueOps = redisTemplate.opsForValue();
        if (valueOps == null) {
            return keyspace;
        }
        String activeGen = valueOps.get(keyspace.activeGenerationKey());
        return (activeGen != null && !activeGen.isBlank()) ? keyspace.withGeneration(activeGen) : keyspace;
    }
}
