package com.kafka.shared.config.properties;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration properties for Kafka producer and consumer
 */
@Getter
@Setter
@Component
@ConfigurationProperties(prefix = "kafka.shared")
public class KafkaSharedProperties {

    /**
     * Kafka broker addresses (comma-separated)
     */
    private String bootstrapServers = "localhost:9092";

    /**
     * Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)
     */
    private String securityProtocol = "PLAINTEXT";

    /**
     * Producer configuration
     */
    private ProducerConfig producer = new ProducerConfig();

    /**
     * Consumer configuration
     */
    private ConsumerConfig consumer = new ConsumerConfig();

    /**
     * Topics configuration
     */
    private TopicsConfig topics = new TopicsConfig();

    /**
     * Auto-create topics on startup
     */
    private boolean autoCreateTopics = false;

    /**
     * MDC (Mapped Diagnostic Context) configuration
     */
    private MDCConfig mdc = new MDCConfig();

    @Getter
    @Setter
    public static class ProducerConfig {
        /**
         * Number of retries for failed sends
         */
        private int retries = 3;

        /**
         * Acks setting (0, 1, all)
         */
        private String acks = "all";

        /**
         * Compression type (none, gzip, snappy, lz4, zstd)
         */
        private String compressionType = "snappy";

        /**
         * Batch size in bytes
         */
        private int batchSize = 16384;

        /**
         * Linger time in milliseconds
         */
        private int lingerMs = 10;

        /**
         * Buffer memory in bytes
         */
        private long bufferMemory = 33554432L; // 32MB
    }

    @Getter
    @Setter
    public static class ConsumerConfig {
        /**
         * Consumer group ID
         */
        private String groupId = "default-group";

        /**
         * Auto commit enabled (default: false for manual commit)
         */
        private boolean autoCommit = false;

        /**
         * Auto commit interval in milliseconds
         */
        private int autoCommitIntervalMs = 1000;

        /**
         * Session timeout in milliseconds
         */
        private int sessionTimeoutMs = 30000;

        /**
         * Max poll records
         */
        private int maxPollRecords = 500;

        /**
         * Max poll interval in milliseconds
         */
        private int maxPollIntervalMs = 300000; // 5 minutes

        /**
         * Auto offset reset (earliest, latest, none)
         */
        private String autoOffsetReset = "earliest";

        /**
         * Isolation level (read_uncommitted, read_committed)
         */
        private String isolationLevel = "read_committed";

        /**
         * Heartbeat interval in milliseconds
         */
        private int heartbeatIntervalMs = 3000;
    }

    @Getter
    @Setter
    public static class TopicsConfig {
        /**
         * Default replication factor
         */
        private short replicationFactor = 3;

        /**
         * Default partitions count
         */
        private int partitions = 3;

        /**
         * Retention period in milliseconds
         */
        private long retentionMs = 604800000L; // 7 days

        /**
         * Dead-letter queue suffix
         */
        private String dlqSuffix = ".dlq";

        /**
         * Error event topic suffix
         */
        private String errorEventSuffix = ".error-events";

        /**
         * Custom topic names mapping
         */
        private Map<String, TopicConfig> topicOverrides = new HashMap<>();
    }

    @Getter
    @Setter
    public static class TopicConfig {
        private String name;
        private int partitions;
        private short replicationFactor;
        private long retentionMs;
    }

    @Getter
    @Setter
    public static class MDCConfig {
        /**
         * Enable MDC context population (default: true)
         */
        private boolean enabled = true;

        /**
         * Include localId in logs (default: true)
         */
        private boolean includeLocalId = true;

        /**
         * Include traceId in logs (default: true)
         */
        private boolean includeTraceId = true;

        /**
         * Include spanId in logs (default: true)
         */
        private boolean includeSpanId = true;

        /**
         * Include correlationId in logs (default: true)
         */
        private boolean includeCorrelationId = true;

        /**
         * Include tenantId in logs (default: true)
         */
        private boolean includeTenantId = true;

        /**
         * Include topic name in logs (default: true)
         */
        private boolean includeTopic = true;

        /**
         * Include offset in logs (default: true)
         */
        private boolean includeOffset = true;
    }
}
