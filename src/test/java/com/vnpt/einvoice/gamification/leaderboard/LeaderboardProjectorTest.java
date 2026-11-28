package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.config.KafkaConfig;
import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LeaderboardProjectorTest {

    @Mock
    LeaderboardApplyService applyService;

    @Mock
    KafkaTemplate<String, CompanyRewardDelta> deltaDltKafkaTemplate;

    @Test
    void appliesDeltasForSinglePartition() {
        ConsumerRecord<String, CompanyRewardDelta> first = record(delta("D-1", "COMPANY-A", 10), 0, 10);
        ConsumerRecord<String, CompanyRewardDelta> second = record(delta("D-2", "COMPANY-B", 20), 0, 11);
        LeaderboardProjector projector = new LeaderboardProjector(applyService);

        projector.consume(List.of(first, second));

        verify(applyService).applyPartitionBatch(List.of(first, second), "company-reward-deltas:0");
    }

    @Test
    void groupsMultiPartitionPollBatchByTopicPartition() {
        ConsumerRecord<String, CompanyRewardDelta> p0 = record(delta("D-1", "COMPANY-A", 10), 0, 10);
        ConsumerRecord<String, CompanyRewardDelta> p1 = record(delta("D-2", "COMPANY-B", 20), 1, 5);
        ConsumerRecord<String, CompanyRewardDelta> p0Next = record(delta("D-3", "COMPANY-C", 30), 0, 11);
        LeaderboardProjector projector = new LeaderboardProjector(applyService);

        projector.consume(List.of(p0, p1, p0Next));

        verify(applyService).applyPartitionBatch(List.of(p0, p0Next), "company-reward-deltas:0");
        verify(applyService).applyPartitionBatch(List.of(p1), "company-reward-deltas:1");
    }

    @Test
    void skipsInvalidDeltas() {
        CompanyRewardDelta invalidPoints = delta("D-BAD", "COMPANY-A", 0);
        CompanyRewardDelta wrongVersion = new CompanyRewardDelta("D-V", "COMPANY-A", 10, Instant.now(), Instant.now(), 99);
        LeaderboardProjector projector = new LeaderboardProjector(applyService);

        projector.consume(List.of(record(invalidPoints, 0, 1), record(wrongVersion, 0, 2)));

        verify(applyService, never()).applyPartitionBatch(anyList(), anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    void routesInvalidDeltasToDltAndIncrementsMetricWhileApplyingValidOnes() {
        when(deltaDltKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        LeaderboardProjector projector = new LeaderboardProjector(
                applyService,
                deltaDltKafkaTemplate,
                "company-reward-deltas.DLT",
                metrics
        );

        ConsumerRecord<String, CompanyRewardDelta> invalid = record(delta("D-BAD", "COMPANY-A", 0), 0, 1);
        ConsumerRecord<String, CompanyRewardDelta> valid = record(delta("D-OK", "COMPANY-B", 20), 0, 2);

        projector.consume(List.of(invalid, valid));

        ArgumentCaptor<ProducerRecord<String, CompanyRewardDelta>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(deltaDltKafkaTemplate).send(captor.capture());
        assertEquals("company-reward-deltas.DLT", captor.getValue().topic());
        assertEquals(
                "INVALID_REWARD_DELTA",
                new String(captor.getValue().headers().lastHeader("x-dlt-reason").value(), StandardCharsets.UTF_8)
        );
        assertEquals(1.0, registry.counter("gamification.projector.deltas.invalid").count());
        verify(applyService).applyPartitionBatch(List.of(valid), "company-reward-deltas:0");
    }

    @Test
    void kafkaErrorHandlerRecordsProjectorFailedMetricOnBatchRetry() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RewardMetrics metrics = new RewardMetrics(registry);
        KafkaConfig config = new KafkaConfig();
        var method = KafkaConfig.class.getDeclaredMethod("kafkaErrorHandler", RewardMetrics.class);
        method.setAccessible(true);
        var handler = (org.springframework.kafka.listener.DefaultErrorHandler) method.invoke(config, metrics);

        ConsumerRecords<String, String> batch = new ConsumerRecords<>(Map.of(
                new TopicPartition("company-reward-deltas", 0),
                List.of(new ConsumerRecord<>("company-reward-deltas", 0, 1L, "k", "v"))
        ), Map.of());
        var consumer = org.mockito.Mockito.mock(org.apache.kafka.clients.consumer.Consumer.class);
        var container = org.mockito.Mockito.mock(org.springframework.kafka.listener.MessageListenerContainer.class);
        org.junit.jupiter.api.Assertions.assertThrows(
                org.springframework.kafka.KafkaException.class,
                () -> handler.handleBatch(new RuntimeException("redis down"), batch, consumer, container, () -> { })
        );

        assertEquals(1.0, registry.counter("gamification.projector.failed").count());
    }

    private CompanyRewardDelta delta(String deltaId, String companyId, long points) {
        Instant now = Instant.now();
        return new CompanyRewardDelta(
                deltaId,
                companyId,
                points,
                now.minusMillis(500),
                now,
                CompanyRewardDelta.SCHEMA_VERSION
        );
    }

    private ConsumerRecord<String, CompanyRewardDelta> record(CompanyRewardDelta delta, int partition, long offset) {
        return new ConsumerRecord<>("company-reward-deltas", partition, offset, delta.companyId(), delta);
    }
}
