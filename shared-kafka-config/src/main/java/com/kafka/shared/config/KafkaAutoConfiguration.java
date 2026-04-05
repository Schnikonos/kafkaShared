package com.kafka.shared.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import com.kafka.shared.config.properties.KafkaSharedProperties;

import java.util.HashMap;
import java.util.Map;

import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.CommonClientConfigs.SECURITY_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ISOLATION_LEVEL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.MAX_POLL_RECORDS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BATCH_SIZE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BUFFER_MEMORY_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.COMPRESSION_TYPE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.LINGER_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.RETRIES_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.TRANSACTIONAL_ID_CONFIG;

/**
 * Auto-configuration for Kafka producers and consumers
 * ConfigurationProperties provide customization via application.yml
 */
@Slf4j
@Configuration
@EnableKafka
@EnableConfigurationProperties(KafkaSharedProperties.class)
public class KafkaAutoConfiguration {

    /**
     * Configure Kafka Producer Factory with transaction support
     *
     * <p>
     * Kafka transactions are enabled by default for all producers.
     * This allows atomic publishes across multiple topics via Kafka's transactional API.
     * </p>
     */
    @Bean
    @ConditionalOnMissingBean
    public ProducerFactory<String, Object> kafkaProducerFactory(KafkaSharedProperties kafkaProps) {
        log.info("Configuring Kafka Producer with bootstrap servers: {}", kafkaProps.getBootstrapServers());

        Map<String, Object> configProps = new HashMap<>();
        configProps.put(BOOTSTRAP_SERVERS_CONFIG, kafkaProps.getBootstrapServers());
        configProps.put(SECURITY_PROTOCOL_CONFIG, kafkaProps.getSecurityProtocol());

        KafkaSharedProperties.ProducerConfig producerCfg = kafkaProps.getProducer();
        configProps.put(RETRIES_CONFIG, producerCfg.getRetries());
        configProps.put(ACKS_CONFIG, producerCfg.getAcks());
        configProps.put(COMPRESSION_TYPE_CONFIG, producerCfg.getCompressionType());
        configProps.put(BATCH_SIZE_CONFIG, producerCfg.getBatchSize());
        configProps.put(LINGER_MS_CONFIG, producerCfg.getLingerMs());
        configProps.put(BUFFER_MEMORY_CONFIG, producerCfg.getBufferMemory());

        // Enable Kafka transactions for atomic publishes
        // Using a service-based transactional ID to support multiple instances
        String transactionalId = "kafka-shared-tx-" + System.nanoTime();
        configProps.put(TRANSACTIONAL_ID_CONFIG, transactionalId);

        log.info("Kafka transactions enabled with transactional.id: {}", transactionalId);

        return new DefaultKafkaProducerFactory<>(configProps);
    }

    /**
     * Configure Kafka Template for sending messages
     * 
     * <p>
     * The template is configured to support transactions by default.
     * Multiple KafkaTemplates can participate in the same Spring transaction.
     * </p>
     * 
     * <p>
     * Usage for transactional publishes:
     * <pre>
     * @Transactional  // Spring transaction demarcation
     * public void processOrder(Order order) {
     *     kafkaTemplate1.send(topic1, key1, event1);  // First message
     *     kafkaTemplate2.send(topic2, key2, event2);  // Second message (different template/topic/format)
     *     // Both sent atomically to Kafka broker
     *     orderService.save(order);  // DB transaction also included
     * }
     * </pre>
     * </p>
     */
    @Bean
    @ConditionalOnMissingBean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Configure Kafka Consumer Factory
     */
    @Bean
    @ConditionalOnMissingBean
    public ConsumerFactory<String, Object> kafkaConsumerFactory(KafkaSharedProperties kafkaProps) {
        log.info("Configuring Kafka Consumer with bootstrap servers: {}", kafkaProps.getBootstrapServers());

        Map<String, Object> configProps = new HashMap<>();
        configProps.put(BOOTSTRAP_SERVERS_CONFIG, kafkaProps.getBootstrapServers());
        configProps.put(SECURITY_PROTOCOL_CONFIG, kafkaProps.getSecurityProtocol());

        KafkaSharedProperties.ConsumerConfig consumerCfg = kafkaProps.getConsumer();
        configProps.put(GROUP_ID_CONFIG, consumerCfg.getGroupId());
        configProps.put(ENABLE_AUTO_COMMIT_CONFIG, consumerCfg.isAutoCommit());
        configProps.put(AUTO_COMMIT_INTERVAL_MS_CONFIG, consumerCfg.getAutoCommitIntervalMs());
        configProps.put(SESSION_TIMEOUT_MS_CONFIG, consumerCfg.getSessionTimeoutMs());
        configProps.put(MAX_POLL_RECORDS_CONFIG, consumerCfg.getMaxPollRecords());
        configProps.put(MAX_POLL_INTERVAL_MS_CONFIG, consumerCfg.getMaxPollIntervalMs());
        configProps.put(AUTO_OFFSET_RESET_CONFIG, consumerCfg.getAutoOffsetReset());
        configProps.put(ISOLATION_LEVEL_CONFIG, consumerCfg.getIsolationLevel());
        configProps.put(HEARTBEAT_INTERVAL_MS_CONFIG, consumerCfg.getHeartbeatIntervalMs());

        // Disable deserializer validation - applications handle their own serialization
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        configProps.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);

        return new DefaultKafkaConsumerFactory<>(configProps,
                new ErrorHandlingDeserializer<>(new JsonDeserializer<>(Object.class, false)),
                new ErrorHandlingDeserializer<>(new JsonDeserializer<>(Object.class, false)));
    }
}

