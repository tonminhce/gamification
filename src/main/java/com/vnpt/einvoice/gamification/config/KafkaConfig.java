package com.vnpt.einvoice.gamification.config;

import com.vnpt.einvoice.gamification.event.CompanyRewardDelta;
import com.vnpt.einvoice.gamification.event.InvoiceIssuedEvent;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Bean
    NewTopic invoiceEventsTopic(
            @Value("${app.kafka.topic}") String topic,
            @Value("${app.kafka.partitions:12}") int partitions,
            @Value("${app.kafka.replication-factor:1}") int replicationFactor,
            @Value("${app.kafka.min-insync-replicas:1}") int minInsyncReplicas
    ) {
        return buildTopic(topic, partitions, replicationFactor, minInsyncReplicas);
    }

    @Bean
    NewTopic companyRewardDeltasTopic(
            @Value("${app.kafka.delta-topic}") String topic,
            @Value("${app.kafka.delta-partitions:${app.kafka.partitions:12}}") int deltaPartitions,
            @Value("${app.kafka.replication-factor:1}") int replicationFactor,
            @Value("${app.kafka.min-insync-replicas:1}") int minInsyncReplicas,
            @Value("${app.kafka.delta-retention-ms:604800000}") long deltaRetentionMs,
            @Value("${app.reward.batch-marker-ttl-seconds:604800}") long markerTtlSeconds
    ) {
        long clampedMarkerTtlSeconds = Math.max(1L, markerTtlSeconds);
        long markerTtlMs = clampedMarkerTtlSeconds > Long.MAX_VALUE / 1_000L
                ? Long.MAX_VALUE
                : clampedMarkerTtlSeconds * 1_000L;
        long effectiveRetentionMs = Math.max(Math.max(1_000L, deltaRetentionMs), markerTtlMs);
        return buildTopic(topic, deltaPartitions, replicationFactor, minInsyncReplicas, effectiveRetentionMs);
    }

    @Bean
    NewTopic invoiceEventsDltTopic(
            @Value("${app.kafka.dlt-topic}") String topic,
            @Value("${app.kafka.dlt-partitions:1}") int dltPartitions,
            @Value("${app.kafka.replication-factor:1}") int replicationFactor,
            @Value("${app.kafka.min-insync-replicas:1}") int minInsyncReplicas
    ) {
        return buildTopic(topic, dltPartitions, replicationFactor, minInsyncReplicas, -1L);
    }

    @Bean
    NewTopic companyRewardDeltasDltTopic(
            @Value("${app.kafka.delta-dlt-topic:company-reward-deltas.DLT}") String topic,
            @Value("${app.kafka.dlt-partitions:1}") int dltPartitions,
            @Value("${app.kafka.replication-factor:1}") int replicationFactor,
            @Value("${app.kafka.min-insync-replicas:1}") int minInsyncReplicas
    ) {
        return buildTopic(topic, dltPartitions, replicationFactor, minInsyncReplicas, -1L);
    }

    private static NewTopic buildTopic(
            String name,
            int partitions,
            int replicationFactor,
            int minInsyncReplicas
    ) {
        return buildTopic(name, partitions, replicationFactor, minInsyncReplicas, -1L);
    }

    private static NewTopic buildTopic(
            String name,
            int partitions,
            int replicationFactor,
            int minInsyncReplicas,
            long retentionMs
    ) {
        TopicBuilder builder = TopicBuilder.name(name)
                .partitions(Math.max(1, partitions))
                .replicas(Math.max(1, replicationFactor));
        if (minInsyncReplicas > 1) {
            builder.config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, Integer.toString(minInsyncReplicas));
        }
        if (retentionMs > 0L) {
            builder.config(TopicConfig.RETENTION_MS_CONFIG, Long.toString(retentionMs));
        }
        return builder.build();
    }

    @SuppressWarnings("unchecked")
    @Bean
    KafkaTemplate<String, InvoiceIssuedEvent> invoiceKafkaTemplate(
            ProducerFactory<?, ?> producerFactory
    ) {
        return new KafkaTemplate<>((ProducerFactory<String, InvoiceIssuedEvent>) producerFactory);
    }

    @SuppressWarnings("unchecked")
    @Bean
    KafkaTemplate<String, CompanyRewardDelta> deltaKafkaTemplate(
            ProducerFactory<?, ?> producerFactory
    ) {
        return new KafkaTemplate<>((ProducerFactory<String, CompanyRewardDelta>) producerFactory);
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(RewardMetrics metrics) {
        // Keep retrying without acknowledging so a failed Redis/ledger update cannot be skipped.
        DefaultErrorHandler handler = new DefaultErrorHandler(new FixedBackOff(1_000L, Long.MAX_VALUE));
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                metrics.recordProjectorFailed();
            }

            @Override
            public void failedDelivery(ConsumerRecords<?, ?> records, Exception ex, int deliveryAttempt) {
                metrics.recordProjectorFailed();
            }
        });
        return handler;
    }

    @Bean
    @ConditionalOnExpression("${app.roles.streams-enabled:true} and '${app.dedupe.mode:streams-rocksdb}' == 'external-ledger'")
    ConcurrentKafkaListenerContainerFactory<String, InvoiceIssuedEvent> invoiceExternalLedgerContainerFactory(
            ConsumerFactory<?, ?> baseConsumerFactory,
            DefaultErrorHandler kafkaErrorHandler,
            @Value("${app.streams.application-id:einvoice-reward-streams}") String groupId,
            @Value("${app.streams.threads:6}") int concurrency,
            @Value("${app.dedupe.external-batch-max-poll:1000}") int maxPollRecords
    ) {
        Map<String, Object> props = new HashMap<>(baseConsumerFactory.getConfigurationProperties());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Math.max(1, maxPollRecords));
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.keySet().removeIf(k -> k.startsWith("spring.deserializer.") || k.startsWith("spring.json."));

        ConsumerFactory<String, InvoiceIssuedEvent> consumerFactory = new DefaultKafkaConsumerFactory<>(
                props,
                StringDeserializer::new,
                () -> new ErrorHandlingDeserializer<>(
                        new JacksonJsonDeserializer<>(InvoiceIssuedEvent.class)
                                .ignoreTypeHeaders()
                                .trustedPackages(InvoiceIssuedEvent.class.getPackageName())
                )
        );

        ConcurrentKafkaListenerContainerFactory<String, InvoiceIssuedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(true);
        factory.setConcurrency(Math.max(1, concurrency));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        return factory;
    }
}
