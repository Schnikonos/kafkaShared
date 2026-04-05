package com.kafka.shared.config.topic;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG;

/**
 * Optional topic auto-creation configuration
 * Enable with: kafka.shared.auto-create-topics=true
 */
@Slf4j
@Configuration
@ConditionalOnProperty(
    name = "kafka.shared.auto-create-topics",
    havingValue = "true",
    matchIfMissing = false
)
public class TopicAutoCreationConfig {

    /**
     * Create error event topic
     */
    @Bean
    public NewTopic errorEventTopic(com.kafka.shared.config.properties.KafkaSharedProperties kafkaProps) {
        com.kafka.shared.config.properties.KafkaSharedProperties.TopicsConfig topicCfg = kafkaProps.getTopics();
        return TopicBuilder.name("error-events")
                .partitions(topicCfg.getPartitions())
                .replicas(topicCfg.getReplicationFactor())
                .build();
    }

    /**
     * Create default DLQ topic
     */
    @Bean
    public NewTopic defaultDlqTopic(com.kafka.shared.config.properties.KafkaSharedProperties kafkaProps) {
        com.kafka.shared.config.properties.KafkaSharedProperties.TopicsConfig topicCfg = kafkaProps.getTopics();
        return TopicBuilder.name("default.dlq")
                .partitions(topicCfg.getPartitions())
                .replicas(topicCfg.getReplicationFactor())
                .build();
    }

    /**
     * Kafka AdminClient for topic management
     */
    @Bean
    public AdminClient kafkaAdminClient(com.kafka.shared.config.properties.KafkaSharedProperties kafkaProps) {
        Map<String, Object> adminProps = new HashMap<>();
        adminProps.put(BOOTSTRAP_SERVERS_CONFIG, kafkaProps.getBootstrapServers());
        return AdminClient.create(adminProps);
    }
}

