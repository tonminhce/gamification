package com.vnpt.einvoice.gamification.config;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Shared non-deprecated helper propagating Spring Kafka common/security/SSL/SASL properties
 * into manual {@code KafkaStreams}, {@code AdminClient}, and {@code KafkaConsumer} instances.
 */
public final class KafkaSecurityConfigHelper {

    private KafkaSecurityConfigHelper() {
    }

    public static Map<String, Object> commonClientProperties(
            KafkaConnectionDetails connectionDetails,
            KafkaProperties kafkaProperties
    ) {
        Map<String, Object> props = new LinkedHashMap<>();
        if (kafkaProperties != null) {
            if (kafkaProperties.getProperties() != null) {
                props.putAll(kafkaProperties.getProperties());
            }
            if (kafkaProperties.getSecurity() != null && kafkaProperties.getSecurity().getProtocol() != null) {
                props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, kafkaProperties.getSecurity().getProtocol());
            }
            applySsl(kafkaProperties.getSsl(), props);
        }
        if (connectionDetails != null && connectionDetails.getSecurityProtocol() != null) {
            props.putIfAbsent(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, connectionDetails.getSecurityProtocol());
        }
        return props;
    }

    public static Map<String, Object> streamsProperties(
            KafkaConnectionDetails connectionDetails,
            KafkaProperties kafkaProperties
    ) {
        Map<String, Object> props = commonClientProperties(connectionDetails, kafkaProperties);
        if (kafkaProperties != null && kafkaProperties.getStreams() != null) {
            KafkaProperties.Streams streams = kafkaProperties.getStreams();
            if (streams.getProperties() != null) {
                props.putAll(streams.getProperties());
            }
            if (streams.getSecurity() != null && streams.getSecurity().getProtocol() != null) {
                props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, streams.getSecurity().getProtocol());
            }
            applySsl(streams.getSsl(), props);
        }
        return props;
    }

    public static Map<String, Object> adminProperties(
            KafkaConnectionDetails connectionDetails,
            KafkaProperties kafkaProperties
    ) {
        Map<String, Object> props = commonClientProperties(connectionDetails, kafkaProperties);
        if (kafkaProperties != null && kafkaProperties.getAdmin() != null) {
            KafkaProperties.Admin admin = kafkaProperties.getAdmin();
            if (admin.getProperties() != null) {
                props.putAll(admin.getProperties());
            }
            if (admin.getSecurity() != null && admin.getSecurity().getProtocol() != null) {
                props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, admin.getSecurity().getProtocol());
            }
            applySsl(admin.getSsl(), props);
        }
        return props;
    }

    public static Map<String, Object> consumerProperties(
            KafkaConnectionDetails connectionDetails,
            KafkaProperties kafkaProperties
    ) {
        Map<String, Object> props = commonClientProperties(connectionDetails, kafkaProperties);
        if (kafkaProperties != null && kafkaProperties.getConsumer() != null) {
            KafkaProperties.Consumer consumer = kafkaProperties.getConsumer();
            if (consumer.getProperties() != null) {
                props.putAll(consumer.getProperties());
            }
            if (consumer.getSecurity() != null && consumer.getSecurity().getProtocol() != null) {
                props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, consumer.getSecurity().getProtocol());
            }
            applySsl(consumer.getSsl(), props);
        }
        return props;
    }

    private static void applySsl(KafkaProperties.Ssl ssl, Map<String, Object> props) {
        if (ssl == null) {
            return;
        }
        if (ssl.getProtocol() != null) {
            props.put(SslConfigs.SSL_PROTOCOL_CONFIG, ssl.getProtocol());
        }
        if (ssl.getKeyStoreType() != null) {
            props.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, ssl.getKeyStoreType());
        }
        if (ssl.getKeyStorePassword() != null) {
            props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, ssl.getKeyStorePassword());
        }
        if (ssl.getKeyPassword() != null) {
            props.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, ssl.getKeyPassword());
        }
        if (ssl.getTrustStoreType() != null) {
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, ssl.getTrustStoreType());
        }
        if (ssl.getTrustStorePassword() != null) {
            props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, ssl.getTrustStorePassword());
        }
    }
}
