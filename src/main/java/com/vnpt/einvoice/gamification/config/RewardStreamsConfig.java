package com.vnpt.einvoice.gamification.config;

import com.vnpt.einvoice.gamification.ledger.DedupeLedger;
import com.vnpt.einvoice.gamification.metrics.RewardMetrics;
import com.vnpt.einvoice.gamification.streams.RewardTopology;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

@Configuration
@ConditionalOnProperty(name = "app.dedupe.mode", havingValue = "streams-rocksdb", matchIfMissing = true)
public class RewardStreamsConfig {

    private static final Logger log = LoggerFactory.getLogger(RewardStreamsConfig.class);

    @Bean
    @ConditionalOnProperty(name = "app.roles.streams-enabled", havingValue = "true", matchIfMissing = true)
    Topology rewardTopology(
            @Value("${app.kafka.topic}") String sourceTopic,
            @Value("${app.kafka.delta-topic}") String deltaTopic,
            @Value("${app.kafka.dlt-topic}") String dltTopic,
            @Value("${app.dedupe.retention-ms:86400000}") long dedupeRetentionMs,
            @Value("${app.dedupe.bloom-expected-insertions:4000000}") int bloomExpectedInsertions,
            @Value("${app.dedupe.max-future-skew-ms:300000}") long maxFutureSkewMs,
            @Value("${app.dedupe.bloom-buckets:12}") int bloomBuckets,
            @Value("${app.streams.bloom-warmup-max-keys:2000000}") int bloomWarmupMaxKeys,
            @Value("${app.window.size-ms:500}") long windowSizeMs,
            @Value("${app.window.punctuation-ms:100}") long punctuationMs,
            RewardMetrics metrics,
            @Autowired(required = false) DedupeLedger externalLedger
    ) {
        return RewardTopology.build(
                sourceTopic,
                deltaTopic,
                dltTopic,
                dedupeRetentionMs,
                bloomExpectedInsertions,
                maxFutureSkewMs,
                bloomBuckets,
                bloomWarmupMaxKeys,
                windowSizeMs,
                punctuationMs,
                metrics,
                externalLedger
        );
    }

    @Bean(destroyMethod = "")
    @ConditionalOnProperty(name = "app.roles.streams-enabled", havingValue = "true", matchIfMissing = true)
    KafkaStreams rewardStreams(
            Topology rewardTopology,
            KafkaConnectionDetails connectionDetails,
            RewardMetrics metrics,
            @Value("${app.streams.application-id}") String applicationId,
            @Value("${app.streams.threads}") int threads,
            @Value("${app.streams.standby-replicas:0}") int standbyReplicas,
            @Value("${app.streams.commit-interval-ms}") long commitIntervalMs,
            @Value("${app.streams.state-dir}") String stateDir,
            @Value("${app.streams.cache-max-bytes-mb:64}") long cacheMaxBytesMb,
            @Value("${app.kafka.replication-factor:1}") int replicationFactor,
            @Value("${app.kafka.min-insync-replicas:1}") int minInsyncReplicas,
            @Value("${app.streams.rocksdb-block-cache-mb:256}") long blockCacheMb,
            @Value("${app.streams.rocksdb-write-buffer-mb:16}") long writeBufferMb
    ) {
        List<String> servers = connectionDetails.getStreams().getBootstrapServers();
        if (servers == null || servers.isEmpty()) {
            servers = connectionDetails.getBootstrapServers();
        }
        String bootstrapServers = String.join(",", servers);

        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, commitIntervalMs);
        properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, replicationFactor);
        properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, threads);
        if (standbyReplicas > 0) {
            properties.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, standbyReplicas);
        }
        if (minInsyncReplicas > 1) {
            properties.put(
                    StreamsConfig.topicPrefix(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG),
                    Integer.toString(minInsyncReplicas)
            );
        }
        properties.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        properties.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, Math.max(1L, cacheMaxBytesMb) * 1024L * 1024L);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        properties.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, LogAndSkipOnInvalidTimestamp.class);
        properties.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, HighThroughputRocksDBConfig.class);
        properties.put(HighThroughputRocksDBConfig.BLOCK_CACHE_MB_CONFIG, blockCacheMb);
        properties.put(HighThroughputRocksDBConfig.WRITE_BUFFER_MB_CONFIG, writeBufferMb);
        properties.put(
                StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class
        );
        properties.put(
                StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG),
                "earliest"
        );
        properties.put(
                StreamsConfig.consumerPrefix(ConsumerConfig.MAX_POLL_RECORDS_CONFIG),
                2_500
        );
        properties.put(
                StreamsConfig.producerPrefix(ProducerConfig.ACKS_CONFIG),
                "all"
        );
        properties.put(
                StreamsConfig.producerPrefix(ProducerConfig.COMPRESSION_TYPE_CONFIG),
                "lz4"
        );
        properties.put(
                StreamsConfig.producerPrefix(ProducerConfig.BATCH_SIZE_CONFIG),
                131_072
        );
        properties.put(
                StreamsConfig.producerPrefix(ProducerConfig.BUFFER_MEMORY_CONFIG),
                134_217_728L
        );

        KafkaStreams streams = new KafkaStreams(rewardTopology, properties);
        streams.setStateListener((newState, oldState) ->
                metrics.setStreamsError(newState == KafkaStreams.State.ERROR
                        || newState == KafkaStreams.State.PENDING_ERROR));
        streams.setUncaughtExceptionHandler(exception -> {
            log.error("Uncaught exception in Kafka Streams thread, shutting down client", exception);
            metrics.setStreamsError(true);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        return streams;
    }

    @Bean
    @ConditionalOnProperty(name = "app.roles.streams-enabled", havingValue = "true", matchIfMissing = true)
    SmartLifecycle rewardStreamsLifecycle(KafkaStreams rewardStreams) {
        return new SmartLifecycle() {
            private volatile boolean running;

            @Override
            public void start() {
                // Start after topic beans and KafkaAdmin refresh so fresh brokers never hit MissingSourceTopicException.
                rewardStreams.start();
                running = true;
            }

            @Override
            public void stop() {
                running = false;
                rewardStreams.close(Duration.ofSeconds(45));
            }

            @Override
            public boolean isRunning() {
                return running && rewardStreams.state().isRunningOrRebalancing();
            }
        };
    }

    @Bean
    @ConditionalOnProperty(name = "app.roles.streams-enabled", havingValue = "true", matchIfMissing = true)
    HealthIndicator kafkaStreamsHealthIndicator(KafkaStreams rewardStreams) {
        return () -> {
            KafkaStreams.State state = rewardStreams.state();
            Health.Builder builder = state.isRunningOrRebalancing() ? Health.up() : Health.down();
            return builder.withDetail("state", state.name()).build();
        };
    }

    @Bean
    @ConditionalOnProperty(name = "app.roles.streams-enabled", havingValue = "true", matchIfMissing = true)
    HealthIndicator kafkaStreamsLivenessHealthIndicator(KafkaStreams rewardStreams) {
        return () -> {
            KafkaStreams.State state = rewardStreams.state();
            boolean down = state == KafkaStreams.State.ERROR
                    || state == KafkaStreams.State.PENDING_ERROR
                    || state == KafkaStreams.State.NOT_RUNNING;
            Health.Builder builder = down ? Health.down() : Health.up();
            return builder.withDetail("state", state.name()).build();
        };
    }
}
