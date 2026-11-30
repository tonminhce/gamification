package com.vnpt.einvoice.gamification.invoice;

import com.vnpt.einvoice.gamification.config.KafkaSecurityConfigHelper;
import com.vnpt.einvoice.gamification.exception.OverloadException;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Downstream lag- and queue-age-aware admission controller for REST ingress.
 *
 * <p>Rather than relying solely on the local producer {@link java.util.concurrent.Semaphore},
 * this guard asynchronously polls Kafka consumer group lag across {@code invoice-events} and
 * {@code company-reward-deltas}, estimates queue drain age from observed throughput, and sheds
 * new load with {@code 503 Retry-After} before downstream Streams/Redis backlogs grow unboundedly.
 */
@Component
@ConditionalOnProperty(name = "app.roles.ingress-enabled", havingValue = "true", matchIfMissing = true)
public class IngressBackpressureGuard implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(IngressBackpressureGuard.class);

    public record BackpressureSnapshot(
            boolean saturated,
            long totalLag,
            long estimatedQueueAgeMs,
            int recommendedRetryAfterSeconds,
            String reason
    ) {
        static final BackpressureSnapshot HEALTHY = new BackpressureSnapshot(false, 0L, 0L, 1, "");
    }

    private final boolean enabled;
    private final long maxConsumerLag;
    private final long maxQueueAgeMs;
    private final long pollIntervalMs;
    private final long assumedDrainRatePerSecond;
    private final String invoiceTopic;
    private final String deltaTopic;
    private final String streamsGroupId;
    private final String projectorGroupId;
    private final KafkaConnectionDetails kafkaConnectionDetails;
    private final KafkaProperties kafkaProperties;
    private final RewardMetrics metrics;
    private final AtomicReference<BackpressureSnapshot> snapshot = new AtomicReference<>(BackpressureSnapshot.HEALTHY);

    private volatile ScheduledExecutorService scheduler;
    private volatile boolean running;
    private long lastObservedCommittedOffsetSum = -1L;
    private long lastPollNanos = 0L;
    private double smoothedDrainRatePerSec;

    public static IngressBackpressureGuard noop() {
        return new IngressBackpressureGuard(
                false, Long.MAX_VALUE, Long.MAX_VALUE, 1_000L, 100_000L,
                "invoice-events", "company-reward-deltas",
                "einvoice-reward-streams", "einvoice-gamification",
                null, null, RewardMetrics.noop()
        );
    }

    @Autowired
    public IngressBackpressureGuard(
            @Value("${app.ingest.backpressure.enabled:false}") boolean enabled,
            @Value("${app.ingest.backpressure.max-consumer-lag:500000}") long maxConsumerLag,
            @Value("${app.ingest.backpressure.max-queue-age-ms:10000}") long maxQueueAgeMs,
            @Value("${app.ingest.backpressure.poll-interval-ms:1000}") long pollIntervalMs,
            @Value("${app.ingest.backpressure.baseline-drain-rate:100000}") long assumedDrainRatePerSecond,
            @Value("${app.kafka.topic:invoice-events}") String invoiceTopic,
            @Value("${app.kafka.delta-topic:company-reward-deltas}") String deltaTopic,
            @Value("${app.streams.application-id:einvoice-reward-streams}") String streamsGroupId,
            @Value("${spring.kafka.consumer.group-id:einvoice-gamification}") String projectorGroupId,
            @Autowired(required = false) KafkaConnectionDetails kafkaConnectionDetails,
            @Autowired(required = false) KafkaProperties kafkaProperties,
            RewardMetrics metrics
    ) {
        this.enabled = enabled;
        this.maxConsumerLag = Math.max(1L, maxConsumerLag);
        this.maxQueueAgeMs = Math.max(100L, maxQueueAgeMs);
        this.pollIntervalMs = Math.max(200L, pollIntervalMs);
        this.assumedDrainRatePerSecond = Math.max(1_000L, assumedDrainRatePerSecond);
        this.smoothedDrainRatePerSec = this.assumedDrainRatePerSecond;
        this.invoiceTopic = invoiceTopic;
        this.deltaTopic = deltaTopic;
        this.streamsGroupId = streamsGroupId;
        this.projectorGroupId = projectorGroupId;
        this.kafkaConnectionDetails = kafkaConnectionDetails;
        this.kafkaProperties = kafkaProperties;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
    }

    public void checkAdmission(int requestedEvents) {
        if (!enabled) {
            return;
        }
        BackpressureSnapshot current = snapshot.get();
        if (current.saturated()) {
            metrics.recordRejectedLag(requestedEvents);
            throw new OverloadException(
                    "Downstream pipeline backpressure active (" + current.reason() + "); retry shortly",
                    current.recommendedRetryAfterSeconds()
            );
        }
    }

    /**
     * Evaluates lag/queue-age directly (also usable by tests without live Kafka polling).
     */
    public BackpressureSnapshot evaluateLag(long totalLag, long committedDelta, long elapsedNanos) {
        if (elapsedNanos > 0L && lastObservedCommittedOffsetSum >= 0L && committedDelta > 0L) {
            double instantRate = (committedDelta * 1_000_000_000.0) / elapsedNanos;
            smoothedDrainRatePerSec = Math.max(100.0, 0.3 * instantRate + 0.7 * smoothedDrainRatePerSec);
        }
        long effectiveLag = Math.max(0L, totalLag);
        long queueAgeMs = Math.round((effectiveLag / Math.max(100.0, smoothedDrainRatePerSec)) * 1_000.0);
        metrics.updateDownstreamLag(effectiveLag, queueAgeMs);

        if (!enabled) {
            snapshot.set(BackpressureSnapshot.HEALTHY);
            return BackpressureSnapshot.HEALTHY;
        }

        boolean lagExceeded = effectiveLag > maxConsumerLag;
        boolean ageExceeded = effectiveLag > 0L && queueAgeMs > maxQueueAgeMs;
        if (!lagExceeded && !ageExceeded) {
            BackpressureSnapshot healthy = new BackpressureSnapshot(false, effectiveLag, queueAgeMs, 1, "");
            snapshot.set(healthy);
            return healthy;
        }

        int retryAfter = (int) Math.min(30L, Math.max(1L, (queueAgeMs + 999L) / 1000L));
        String reason = lagExceeded
                ? "consumerLag=" + effectiveLag + " > " + maxConsumerLag
                : "estimatedQueueAgeMs=" + queueAgeMs + " > " + maxQueueAgeMs;
        BackpressureSnapshot saturated = new BackpressureSnapshot(true, effectiveLag, queueAgeMs, retryAfter, reason);
        snapshot.set(saturated);
        return saturated;
    }

    public BackpressureSnapshot currentSnapshot() {
        return snapshot.get();
    }

    void pollOnce() {
        if (!enabled || kafkaConnectionDetails == null) {
            return;
        }
        List<String> servers = kafkaConnectionDetails.getBootstrapServers();
        if (servers == null || servers.isEmpty()) {
            return;
        }
        Map<String, Object> props = new HashMap<>(
                KafkaSecurityConfigHelper.adminProperties(kafkaConnectionDetails, kafkaProperties));
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", servers));
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 2000);
        try (AdminClient admin = AdminClient.create(props)) {
            GroupLagResult streamsLag = computeGroupLag(admin, streamsGroupId, invoiceTopic);
            GroupLagResult projectorLag = computeGroupLag(admin, projectorGroupId, deltaTopic);
            long totalLag = streamsLag.lag() + projectorLag.lag();
            long committedSum = streamsLag.committedSum() + projectorLag.committedSum();
            long nowNanos = System.nanoTime();
            long committedDelta = lastObservedCommittedOffsetSum >= 0L
                    ? Math.max(0L, committedSum - lastObservedCommittedOffsetSum)
                    : 0L;
            long elapsedNanos = lastPollNanos > 0L ? (nowNanos - lastPollNanos) : 0L;
            lastObservedCommittedOffsetSum = committedSum;
            lastPollNanos = nowNanos;
            evaluateLag(totalLag, committedDelta, elapsedNanos);
        } catch (Exception ex) {
            log.debug("Backpressure lag probe skipped: {}", ex.getMessage());
        }
    }

    private static GroupLagResult computeGroupLag(AdminClient admin, String groupId, String topic) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(2, TimeUnit.SECONDS);
        Map<TopicPartition, OffsetSpec> latestQuery = new HashMap<>();
        long committedSum = 0L;
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
            if (topic.equals(entry.getKey().topic()) && entry.getValue() != null) {
                latestQuery.put(entry.getKey(), OffsetSpec.latest());
                committedSum += Math.max(0L, entry.getValue().offset());
            }
        }
        if (latestQuery.isEmpty()) {
            return new GroupLagResult(0L, 0L);
        }
        var endOffsets = admin.listOffsets(latestQuery).all().get(2, TimeUnit.SECONDS);
        long lag = 0L;
        for (TopicPartition tp : latestQuery.keySet()) {
            OffsetAndMetadata c = committed.get(tp);
            var endInfo = endOffsets.get(tp);
            if (c != null && endInfo != null) {
                lag += Math.max(0L, endInfo.offset() - c.offset());
            }
        }
        return new GroupLagResult(lag, committedSum);
    }

    @Override
    public void start() {
        running = true;
        if (!enabled) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ingress-backpressure-guard");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(this::pollOnce, pollIntervalMs, pollIntervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        running = false;
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private record GroupLagResult(long lag, long committedSum) {
    }
}
