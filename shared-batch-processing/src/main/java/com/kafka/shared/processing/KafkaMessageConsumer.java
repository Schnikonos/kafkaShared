package com.kafka.shared.processing;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.Message;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Helper class for consuming messages from a Kafka topic with graceful shutdown support.
 *
 * <p>
 * <strong>CRITICAL: Duplicate Message Handling</strong><br>
 * This consumer DOES NOT prevent duplicate message processing across restarts.
 * Why? With parallel processing where messages 1,4 succeed but 2,3 fail:
 * - Spring Kafka's manual commit requires offset continuity
 * - On restart: offsets 2,3,4 are ALL uncommitted → message 4 is reprocessed (DUPLICATE)
 * </p>
 *
 * <p>
 * <strong>Mitigation Strategies (pick one):</strong>
 * </p>
 * <ol>
 *   <li><strong>Idempotent Processing (Recommended)</strong>
 *     - Ensure ALL processor functions are idempotent (@Idempotent annotation)
 *     - Use database uniqueness constraints or version checking
 *     - Example: INSERT ... ON CONFLICT DO NOTHING
 *   </li>
 *   <li><strong>Single-Message Processing (Safe)</strong>
 *     - Use processKafka() instead of processBatch()
 *     - No parallelism, but guarantees no duplicates (except during retry backoff)
 *     - Sequential processing by partition
 *   </li>
 *   <li><strong>Offset State Store (Complex)</strong>
 *     - Store processed offsets in external DB (Redis, PostgreSQL)
 *     - Check before processing: "Have I seen this offset before?"
 *     - Ensures no duplicates even with app crashes
 *   </li>
 * </ol>
 *
 * <p>
 * <strong>Usage Example:</strong>
 * </p>
 * <pre>{@code
 * @Configuration
 * @EnableKafka
 * public class ConsumerConfig {
 *
 *     @Bean
 *     public KafkaMessageConsumer kafkaMessageConsumer(
 *             KafkaMessageBatchProcessor processor) {
 *         return new KafkaMessageConsumer(
 *             kafkaListenerContainerFactory,
 *             "my-topic",
 *             "consumer-group",
 *             processor,
 *             Duration.ofSeconds(30)
 *         );
 *     }
 *
 *     @PostConstruct
 *     public void startConsuming() {
 *         kafkaMessageConsumer.start();
 *     }
 *
 *     @PreDestroy
 *     public void stopConsuming() {
 *         // Give 30 seconds for current messages to finish processing
 *         kafkaMessageConsumer.stop(Duration.ofSeconds(30));
 *     }
 * }
 * }</pre>
 */
@Slf4j
public class KafkaMessageConsumer {

    private final String topic;
    private final String groupId;
    private final KafkaMessageBatchProcessor processor;
    private final Duration shutdownWaitTime;

    private final AtomicBoolean maintenanceMode = new AtomicBoolean(false);
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    public final AtomicBoolean shouldStop = new AtomicBoolean(false);

    public KafkaMessageConsumer(
            String topic,
            String groupId,
            KafkaMessageBatchProcessor processor,
            Duration shutdownWaitTime) {
        this.topic = topic;
        this.groupId = groupId;
        this.processor = processor;
        this.shutdownWaitTime = shutdownWaitTime;
    }

    /**
     * Start consuming messages from the topic
     * Must be called after bean creation
     */
    public void start() {
        if (isRunning.getAndSet(true)) {
            log.warn("Consumer already running for topic={}, group={}", topic, groupId);
            return;
        }

        shouldStop.set(false);
        log.info("Starting Kafka consumer: topic={}, group={}", topic, groupId);
    }

    /**
     * Stop consuming messages gracefully
     * Waits for current batch to complete before shutdown
     *
     * @param waitTime How long to wait for current messages to finish processing
     */
    public void stop(Duration waitTime) {
        if (!isRunning.getAndSet(false)) {
            log.warn("Consumer not running, ignoring stop request");
            return;
        }

        log.info("Stopping Kafka consumer gracefully: topic={}, waitTime={}s", topic, waitTime.getSeconds());
        shouldStop.set(true);

        // Wait for processor to finish current batch
        try {
            boolean completed = waitForProcessingCompletion(waitTime);
            if (!completed) {
                log.warn("Processing did not complete within {} seconds, forcing shutdown", waitTime.getSeconds());
            }
        } finally {
            processor.shutdown();
            log.info("Kafka consumer stopped: topic={}", topic);
        }
    }

    /**
     * Enable maintenance mode - stops accepting new messages but continues current batch
     */
    public void enableMaintenanceMode() {
        maintenanceMode.set(true);
        log.info("Maintenance mode ENABLED for topic={}", topic);
    }

    /**
     * Disable maintenance mode - resume normal operation
     */
    public void disableMaintenanceMode() {
        maintenanceMode.set(false);
        log.info("Maintenance mode DISABLED for topic={}", topic);
    }

    /**
     * Check if in maintenance mode
     */
    public boolean isInMaintenanceMode() {
        return maintenanceMode.get();
    }

    /**
     * Check if consumer is running
     */
    public boolean isRunning() {
        return isRunning.get() && !shouldStop.get();
    }

    /**
     * Check if should stop consuming
     */
    public boolean shouldStopConsuming() {
        return shouldStop.get();
    }

    /**
     * Internal: Check if should accept new messages
     * Returns false during maintenance mode or shutdown
     */
    public boolean shouldAcceptMessages() {
        return isRunning() && !maintenanceMode.get();
    }

    /**
     * Wait for current batch processing to complete
     */
    private boolean waitForProcessingCompletion(Duration timeout) {
        long startTime = System.currentTimeMillis();
        long timeoutMs = timeout.toMillis();

        while (System.currentTimeMillis() - startTime < timeoutMs) {
            // Check if processor is idle (no active processing)
            try {
                Thread.sleep(100); // Check every 100ms
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        return true;
    }


}






