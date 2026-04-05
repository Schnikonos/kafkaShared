package com.kafka.shared.processing;

import com.kafka.shared.error.classification.ErrorClassification;
import com.kafka.shared.error.classification.ErrorClassifier;
import com.kafka.shared.error.publisher.ErrorEventPublisher;
import com.kafka.shared.messaging.avro.ErrorType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;

import java.util.concurrent.TimeUnit;

/**
 * Simplified single-message processor without thread pool management
 * For use in simple consumer scenarios
 */
@Slf4j
public class KafkaMessageProcessor {

    private final ErrorEventPublisher errorEventPublisher;
    private final int maxRetries;
    private final String sourceService;

    public KafkaMessageProcessor(
            String sourceService,
            int maxRetries,
            ErrorEventPublisher errorEventPublisher) {
        this.sourceService = sourceService;
        this.maxRetries = maxRetries;
        this.errorEventPublisher = errorEventPublisher;
    }

    /**
     * Simplified processKafka for single message processing
     * No thread pool or batch handling
     *
     * @param message     The Kafka message
     * @param processor   The processing function
     * @param topicName   Source topic name
     */
    public <T> void processKafka(
            Message<T> message,
            java.util.function.Consumer<Message<T>> processor,
            String topicName) {

        processKafka(message, processor, topicName, null, 0);
    }

    /**
     * Process single message with error handling and manual commit
     *
     * @param message           The Kafka message
     * @param processor         The processing function
     * @param topicName         Source topic name
     * @param acknowledgment    Spring Kafka acknowledgment for manual commit
     * @param currentRetryCount Current retry count
     */
    public <T> void processKafka(
            Message<T> message,
            java.util.function.Consumer<Message<T>> processor,
            String topicName,
            org.springframework.kafka.support.Acknowledgment acknowledgment,
            int currentRetryCount) {

        long startTime = System.currentTimeMillis();
        String messageId = extractMessageId(message);
        String correlationId = (String) extractHeader(message, "correlationId");
        String tenantId = (String) extractHeader(message, "tenantId");

        try {
            log.info("Processing message: id={}, topic={}, partition={}, offset={}, retryCount={}/{}",
                    messageId,
                    topicName,
                    extractHeader(message, "kafka_receivedPartitionId"),
                    extractHeader(message, KafkaHeaders.OFFSET),
                    currentRetryCount,
                    maxRetries);

            // Execute the business logic
            processor.accept(message);

            // Commit after successful processing
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }

            long elapsedMs = System.currentTimeMillis() - startTime;
            log.info("Message processed successfully: id={}, topic={}, elapsedMs={}",
                    messageId, topicName, elapsedMs);

        } catch (Exception e) {
            long elapsedMs = System.currentTimeMillis() - startTime;
            ErrorClassification errorClassification = ErrorClassifier.classify(e);

            log.error("Error processing message: id={}, topic={}, errorType={}, elapsedMs={}, retryCount={}/{}",
                    messageId, topicName, errorClassification, elapsedMs, currentRetryCount, maxRetries, e);

            handleProcessingError(
                    message,
                    e,
                    errorClassification,
                    currentRetryCount,
                    topicName,
                    messageId,
                    correlationId,
                    tenantId,
                    acknowledgment);
        }
    }

    /**
     * Handle processing error with retries and DLQ routing
     */
    private <T> void handleProcessingError(
            Message<T> message,
            Exception exception,
            ErrorClassification errorClassification,
            int currentRetryCount,
            String topicName,
            String messageId,
            String correlationId,
            String tenantId,
            org.springframework.kafka.support.Acknowledgment acknowledgment) {

        int partition = Integer.parseInt(String.valueOf(extractHeader(message, "kafka_receivedPartitionId")));
        long offset = Long.parseLong(String.valueOf(extractHeader(message, KafkaHeaders.OFFSET)));

        // For Kafka technical errors, retry with exponential backoff
        if (errorClassification == ErrorClassification.KAFKA_TECHNICAL_ERROR) {
            if (currentRetryCount < maxRetries) {
                log.warn("Retrying Kafka technical error: id={}, retryCount={}/{}", messageId, currentRetryCount, maxRetries);

                // Exponential backoff: 2^retryCount * 100ms
                try {
                    long backoffMs = (long) Math.pow(2, currentRetryCount) * 100;
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }

                // Retry by processing again
                processKafka(message, msg -> {}, topicName, acknowledgment, currentRetryCount + 1);
                return;
            } else {
                log.error("Max retries exhausted for Kafka technical error: id={}", messageId);
            }
        }

        // For all errors after retries exhausted, publish to error-event topic and commit
        ErrorType errorType = switch (errorClassification) {
            case BUSINESS_ERROR -> ErrorType.BUSINESS_ERROR;
            case TECHNICAL_ERROR -> ErrorType.TECHNICAL_ERROR;
            case KAFKA_TECHNICAL_ERROR -> ErrorType.KAFKA_TECHNICAL_ERROR;
        };

        errorEventPublisher.publishToErrorTopic(
                topicName,
                messageId,
                sourceService,
                partition,
                offset,
                errorType,
                exception,
                currentRetryCount,
                maxRetries,
                correlationId,
                tenantId,
                extractPayload(message));

        // Commit after publishing error event to prevent reprocessing
        if (acknowledgment != null) {
            acknowledgment.acknowledge();
        }
    }

    /**
     * Extract message ID from headers or UUID
     */
    private <T> String extractMessageId(Message<T> message) {
        Object eventId = extractHeader(message, "eventId");
        if (eventId != null) {
            return eventId.toString();
        }
        return message.getHeaders().getId().toString();
    }

    /**
     * Extract header value safely
     */
    private Object extractHeader(Message<?> message, String headerName) {
        return message.getHeaders().get(headerName);
    }

    /**
     * Extract payload as bytes
     */
    private <T> byte[] extractPayload(Message<T> message) {
        Object payload = message.getPayload();
        if (payload instanceof byte[]) {
            return (byte[]) payload;
        }
        return payload.toString().getBytes();
    }
}

