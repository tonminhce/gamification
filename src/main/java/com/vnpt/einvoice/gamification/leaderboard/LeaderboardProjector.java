package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.EventValidation;
import com.vnpt.einvoice.gamification.exception.EventPublishException;
import com.vnpt.einvoice.gamification.ledger.AuthoritativeRewardLedger;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@ConditionalOnProperty(name = "app.roles.projector-enabled", havingValue = "true", matchIfMissing = true)
public class LeaderboardProjector {

    static final String DLT_REASON_HEADER = "x-dlt-reason";
    static final byte[] INVALID_DELTA_REASON = "INVALID_REWARD_DELTA".getBytes(StandardCharsets.UTF_8);

    private static final Logger log = LoggerFactory.getLogger(LeaderboardProjector.class);
    private static final long DLT_ACK_TIMEOUT_MS = 5_000L;

    private final LeaderboardApplyService applyService;
    private final KafkaTemplate<String, CompanyRewardDelta> deltaDltKafkaTemplate;
    private final String deltaDltTopic;
    private final RewardMetrics metrics;
    private final AuthoritativeRewardLedger authoritativeLedger;

    public LeaderboardProjector(LeaderboardApplyService applyService) {
        this(applyService, null, "company-reward-deltas.DLT", RewardMetrics.noop());
    }

    public LeaderboardProjector(
            LeaderboardApplyService applyService,
            KafkaTemplate<String, CompanyRewardDelta> deltaDltKafkaTemplate,
            String deltaDltTopic,
            RewardMetrics metrics
    ) {
        this(applyService, deltaDltKafkaTemplate, deltaDltTopic, metrics, AuthoritativeRewardLedger.noop());
    }

    @Autowired
    public LeaderboardProjector(
            LeaderboardApplyService applyService,
            @Autowired(required = false) KafkaTemplate<String, CompanyRewardDelta> deltaDltKafkaTemplate,
            @Value("${app.kafka.delta-dlt-topic:company-reward-deltas.DLT}") String deltaDltTopic,
            RewardMetrics metrics,
            @Autowired(required = false) AuthoritativeRewardLedger authoritativeLedger
    ) {
        this.applyService = applyService;
        this.deltaDltKafkaTemplate = deltaDltKafkaTemplate;
        this.deltaDltTopic = deltaDltTopic;
        this.metrics = metrics != null ? metrics : RewardMetrics.noop();
        this.authoritativeLedger = authoritativeLedger != null ? authoritativeLedger : AuthoritativeRewardLedger.noop();
    }

    @KafkaListener(id = "leaderboardProjector", idIsGroup = false, topics = "${app.kafka.delta-topic}", batch = "true")
    public void consume(List<ConsumerRecord<String, CompanyRewardDelta>> records) {
        if (records.isEmpty()) {
            return;
        }

        ConsumerRecord<String, CompanyRewardDelta> firstValid = null;
        boolean singlePartition = true;
        boolean allValid = true;
        List<CompletableFuture<SendResult<String, CompanyRewardDelta>>> dltFutures = null;

        for (ConsumerRecord<String, CompanyRewardDelta> record : records) {
            if (!EventValidation.isValidDelta(record.value())) {
                allValid = false;
                metrics.recordDeltaInvalid();
                log.warn(
                        "Routing invalid company reward delta to DLT {} at topic={} partition={} offset={}",
                        deltaDltTopic,
                        record.topic(),
                        record.partition(),
                        record.offset()
                );
                if (deltaDltKafkaTemplate != null) {
                    if (dltFutures == null) {
                        dltFutures = new ArrayList<>();
                    }
                    dltFutures.add(sendInvalidDeltaToDlt(record));
                }
                continue;
            }
            if (firstValid == null) {
                firstValid = record;
            } else if (singlePartition
                    && (record.partition() != firstValid.partition()
                    || !record.topic().equals(firstValid.topic()))) {
                singlePartition = false;
            }
        }

        awaitDltSends(dltFutures);

        if (firstValid == null) {
            return;
        }

        if (singlePartition) {
            String markerId = firstValid.topic() + ":" + firstValid.partition();
            if (allValid) {
                settleInAuthoritativeLedger(records);
                applyService.applyPartitionBatch(records, markerId);
                return;
            }
            List<ConsumerRecord<String, CompanyRewardDelta>> filtered = new ArrayList<>(records.size());
            for (ConsumerRecord<String, CompanyRewardDelta> record : records) {
                if (EventValidation.isValidDelta(record.value())) {
                    filtered.add(record);
                }
            }
            settleInAuthoritativeLedger(filtered);
            applyService.applyPartitionBatch(filtered, markerId);
            return;
        }

        // Preserve strict single-partition ordering and marker isolation when a poll spans multiple partitions.
        Map<TopicPartition, List<ConsumerRecord<String, CompanyRewardDelta>>> byPartition = new LinkedHashMap<>();
        for (ConsumerRecord<String, CompanyRewardDelta> record : records) {
            if (!EventValidation.isValidDelta(record.value())) {
                continue;
            }
            byPartition.computeIfAbsent(
                    new TopicPartition(record.topic(), record.partition()),
                    ignored -> new ArrayList<>()
            ).add(record);
        }
        for (Map.Entry<TopicPartition, List<ConsumerRecord<String, CompanyRewardDelta>>> entry : byPartition.entrySet()) {
            TopicPartition tp = entry.getKey();
            settleInAuthoritativeLedger(entry.getValue());
            applyService.applyPartitionBatch(entry.getValue(), tp.topic() + ":" + tp.partition());
        }
    }

    private void settleInAuthoritativeLedger(List<ConsumerRecord<String, CompanyRewardDelta>> records) {
        if (!authoritativeLedger.isEnabled() || records == null || records.isEmpty()) {
            return;
        }
        List<CompanyRewardDelta> deltas = new ArrayList<>(records.size());
        for (ConsumerRecord<String, CompanyRewardDelta> record : records) {
            if (record.value() != null) {
                deltas.add(record.value());
            }
        }
        if (!deltas.isEmpty()) {
            authoritativeLedger.settleDeltaBatch(deltas);
        }
    }

    private CompletableFuture<SendResult<String, CompanyRewardDelta>> sendInvalidDeltaToDlt(
            ConsumerRecord<String, CompanyRewardDelta> record
    ) {
        RecordHeaders headers = new RecordHeaders(record.headers());
        headers.remove(DLT_REASON_HEADER);
        headers.add(DLT_REASON_HEADER, INVALID_DELTA_REASON);
        Long ts = record.timestamp() >= 0L ? record.timestamp() : null;
        return deltaDltKafkaTemplate.send(
                new ProducerRecord<>(deltaDltTopic, null, ts, record.key(), record.value(), headers));
    }

    private static void awaitDltSends(List<CompletableFuture<SendResult<String, CompanyRewardDelta>>> futures) {
        if (futures == null || futures.isEmpty()) {
            return;
        }
        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .get(DLT_ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new EventPublishException("Interrupted while sending invalid reward delta to DLT", ex);
        } catch (TimeoutException | ExecutionException ex) {
            throw new EventPublishException("Failed to publish invalid reward delta to DLT", ex);
        }
    }
}
