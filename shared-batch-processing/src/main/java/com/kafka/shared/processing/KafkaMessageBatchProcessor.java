package com.kafka.shared.processing;

import com.kafka.shared.error.publisher.ErrorEventPublisher;
import com.kafka.shared.logging.StructuredLogger;
import com.kafka.shared.logging.mdc.KafkaMDCInterceptor;
import com.kafka.shared.messaging.avro.ErrorType;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;

import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Utility for parallel batch processing of Kafka messages.
 *
 * <p>
 * <strong>DESIGN PHILOSOPHY (Simplified):</strong>
 * </p>
 *
 * <p>
 * <strong>1. Kafka Handles Infrastructure Retries</strong><br>
 * - Consumer deserialize errors: Spring Kafka's CommonErrorHandler retries + DLQ<br>
 * - Producer publish errors: KafkaTemplate retry mechanism (configured in properties)<br>
 * - No custom retry logic in this processor<br>
 * </p>
 *
 * <p>
 * <strong>2. Processor Errors Go to Error Topic (No Auto-Retry)</strong><br>
 * - Processor throws exception → Log to error topic<br>
 * - Humans investigate → Fix code → Replay from error topic<br>
 * - No automatic retry (it's a code bug, not transient)<br>
 * </p>
 *
 * <p>
 * <strong>3. Automatic MDC Logging</strong><br>
 * - KafkaMDCInterceptor automatically applied before processing<br>
 * - All logs include traceId, correlationId, eventId in MDC<br>
 * - Standardized logging format for all events<br>
 * </p>
 *
 * <p>
 * <strong>4. Transactional Message Publishing</strong><br>
 * - Kafka transactions are configured by default in shared-kafka-config<br>
 * - Use Spring's @Transactional to atomically publish to multiple topics<br>
 * - Multiple KafkaTemplates can participate in same transaction<br>
 * - See TRANSACTIONS.md for usage examples<br>
 * </p>
 */
public class KafkaMessageBatchProcessor {

    private final StructuredLogger log = new StructuredLogger(this.getClass());
    private final ExecutorService executorService;
    private final ErrorEventPublisher errorEventPublisher;
    private final int parallelism;
    private final String sourceService;

    public KafkaMessageBatchProcessor(
            int parallelism,
            String sourceService,
            ErrorEventPublisher errorEventPublisher) {
        this.parallelism = parallelism;
        this.sourceService = sourceService;
        this.errorEventPublisher = errorEventPublisher;
        this.executorService = Executors.newFixedThreadPool(parallelism);
    }

    /**
     * Process a batch of messages in parallel with NO grouping
     * All messages are processed in parallel for maximum throughput
     */
    public <T> void processBatch(
            List<Message<T>> messages,
            Consumer<Message<T>> processor,
            Acknowledgment acknowledgment,
            String topicName) {
        processBatch(messages, processor,
            msg -> extractMessageId(msg),
            acknowledgment, topicName);
    }

    /**
     * Process a batch of messages in parallel, grouped by custom key extractor
     * Messages with the same key are processed sequentially
     */
    public <T> void processBatch(
            List<Message<T>> messages,
            Consumer<Message<T>> processor,
            java.util.function.Function<Message<T>, String> keyExtractor,
            Acknowledgment acknowledgment,
            String topicName) {

        long startTime = System.currentTimeMillis();

        var groupedMessages = messages.stream()
                .collect(Collectors.groupingByConcurrent(keyExtractor));

        CountDownLatch latch = new CountDownLatch(groupedMessages.size());
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger errorCount = new AtomicInteger(0);

        groupedMessages.forEach((key, msgGroup) -> {
            executorService.submit(() -> {
                try {
                    for (Message<T> message : msgGroup) {
                        try {
                            processMessageInternal(message, processor, topicName, acknowledgment);
                            successCount.incrementAndGet();
                        } catch (Exception e) {
                            log.error("BatchMessage", "GroupError", "Error in group",
                                    e,
                                    pair("key", key),
                                    pair("id", extractMessageId(message)));
                            errorCount.incrementAndGet();
                        }
                    }
                } finally {
                    latch.countDown();
                }
            });
        });

        try {
            latch.await();

            long elapsedMs = System.currentTimeMillis() - startTime;
            log.info("BatchProcessing", "Complete", "Batch processing completed",
                    pair("totalMessages", messages.size()),
                    pair("successCount", successCount.get()),
                    pair("errorCount", errorCount.get()),
                    pair("elapsedMs", elapsedMs));

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("BatchProcessing", "Interrupted", "Batch processing interrupted",
                    e, pair("topic", topicName));
        }
    }

    /**
     * Process a single message with error handling
     */
    public <T> void processKafka(
            Message<T> message,
            Consumer<Message<T>> processor,
            String topicName,
            Acknowledgment acknowledgment) {

        // Automatically populate MDC
        KafkaMDCInterceptor.populateMDC(message);

        long startTime = System.currentTimeMillis();
        String messageId = extractMessageId(message);

        try {
            log.info("ProcessMessage", "Start", "Starting message processing",
                    pair("id", messageId),
                    pair("partition", extractHeader(message, "kafka_receivedPartitionId")),
                    pair("offset", extractHeader(message, KafkaHeaders.OFFSET)));

            processor.accept(message);

            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }

            long elapsedMs = System.currentTimeMillis() - startTime;
            log.info("ProcessMessage", "Success", "Message processed successfully",
                    pair("id", messageId),
                    pair("elapsedMs", elapsedMs));

        } catch (Exception e) {
            long elapsedMs = System.currentTimeMillis() - startTime;

            log.error("ProcessMessage", "Error", "Processor threw exception",
                    e,
                    pair("id", messageId),
                    pair("error", e.getClass().getSimpleName()),
                    pair("elapsedMs", elapsedMs));

            publishErrorEvent(message, messageId, topicName, e);

            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }

        } finally {
            KafkaMDCInterceptor.clearMDC();
        }
    }

    /**
     * Process a single message internally (used in batch processing)
     */
    private <T> void processMessageInternal(
            Message<T> message,
            Consumer<Message<T>> processor,
            String topicName,
            Acknowledgment acknowledgment) {

        KafkaMDCInterceptor.populateMDC(message);

        String messageId = extractMessageId(message);
        long startTime = System.currentTimeMillis();

        try {
            log.debug("BatchMessage", "Process", "Processing batched message",
                    pair("id", messageId));

            processor.accept(message);

            long elapsedMs = System.currentTimeMillis() - startTime;
            log.debug("BatchMessage", "Success", "Batched message processed successfully",
                    pair("id", messageId),
                    pair("elapsedMs", elapsedMs));

            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }

        } catch (Exception e) {
            long elapsedMs = System.currentTimeMillis() - startTime;

            log.error("BatchMessage", "Error", "Processor threw exception",
                    e,
                    pair("id", messageId),
                    pair("error", e.getClass().getSimpleName()),
                    pair("elapsedMs", elapsedMs));

            publishErrorEvent(message, messageId, topicName, e);

            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }

        } finally {
            KafkaMDCInterceptor.clearMDC();
        }
    }

    /**
     * Publish error event to error topic
     */
    private <T> void publishErrorEvent(
            Message<T> message,
            String messageId,
            String topicName,
            Exception exception) {

        try {
            int partition = Integer.parseInt(String.valueOf(extractHeader(message, "kafka_receivedPartitionId")));
            long offset = Long.parseLong(String.valueOf(extractHeader(message, KafkaHeaders.OFFSET)));
            String correlationId = (String) extractHeader(message, "correlationId");
            String tenantId = (String) extractHeader(message, "tenantId");

            errorEventPublisher.publishToErrorTopic(
                    topicName,
                    messageId,
                    sourceService,
                    partition,
                    offset,
                    ErrorType.PROCESSOR_ERROR,
                    exception,
                    0,
                    0,
                    correlationId,
                    tenantId,
                    extractPayload(message));

            log.debug("ErrorEvent", "Published", "Error event published to error topic",
                    pair("messageId", messageId));

        } catch (Exception publishError) {
            log.error("ErrorEvent", "PublishFailed", "Failed to publish error event",
                    publishError,
                    pair("messageId", messageId),
                    pair("originalError", exception.getClass().getSimpleName()));
        }
    }

    private static Map.Entry<String, Object> pair(String key, Object value) {
        return new AbstractMap.SimpleEntry<>(key, value);
    }

    private <T> String extractMessageId(Message<T> message) {
        Object eventId = extractHeader(message, "eventId");
        if (eventId != null) {
            return eventId.toString();
        }
        return message.getHeaders().getId().toString();
    }

    private Object extractHeader(Message<?> message, String headerName) {
        return message.getHeaders().get(headerName);
    }

    private <T> byte[] extractPayload(Message<T> message) {
        Object payload = message.getPayload();
        if (payload instanceof byte[]) {
            return (byte[]) payload;
        }
        return payload.toString().getBytes();
    }

    public void shutdown() {
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(30, java.util.concurrent.TimeUnit.SECONDS)) {
                executorService.shutdownNow();
                log.warn("Shutdown", "Timeout", "Executor service did not terminate in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Shutdown", "Interrupted", "Interrupted while waiting for executor shutdown", e);
        }
    }
}








