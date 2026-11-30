package com.vnpt.einvoice.gamification.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaConfigTest {

    @Test
    void companyRewardDeltasTopicRetentionIsAtLeastMarkerTtlMillis() {
        KafkaConfig config = new KafkaConfig();

        // When configured deltaRetentionMs (1h) < markerTtlSeconds (7 days), retention.ms scales up to markerTtlSeconds * 1000
        NewTopic topicWithFloor = config.companyRewardDeltasTopic(
                "company-reward-deltas",
                12,
                3,
                2,
                3_600_000L,
                604_800L
        );
        assertEquals("604800000", topicWithFloor.configs().get(TopicConfig.RETENTION_MS_CONFIG));
        assertEquals("2", topicWithFloor.configs().get(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG));

        // When configured deltaRetentionMs (14 days) > markerTtlSeconds (7 days), keep the larger deltaRetentionMs
        NewTopic topicWithLargerRetention = config.companyRewardDeltasTopic(
                "company-reward-deltas",
                12,
                1,
                1,
                1_209_600_000L,
                604_800L
        );
        assertEquals("1209600000", topicWithLargerRetention.configs().get(TopicConfig.RETENTION_MS_CONFIG));
    }
}
