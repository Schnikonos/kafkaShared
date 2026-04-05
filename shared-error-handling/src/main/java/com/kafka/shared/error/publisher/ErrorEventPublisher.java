package com.kafka.shared.error.publisher;

import com.kafka.shared.messaging.avro.ErrorEvent;
import com.kafka.shared.messaging.avro.ErrorType;
import com.kafka.shared.messaging.contracts.EventEnvelopeFactory;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;

/**
 * Service to publish error events to error topic and DLQ
 */
@Slf4j
@Service
public class ErrorEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public ErrorEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Publish error event to DLQ topic
     */
    public void publishToErrorTopic(
            String topicName,
            String originalEventId,
            String sourceService,
            int partition,
            long offset,
            ErrorType errorType,
            Throwable exception,
            int retryCount,
            int maxRetries,
            String correlationId,
            String tenantId,
            byte[] originalPayload) {

        String errorEventTopic = topicName + ".error-events";

        ErrorEvent errorEvent = EventEnvelopeFactory.createErrorEvent(
                originalEventId,
                sourceService,
                topicName,
                partition,
                offset,
                errorType,
                exception,
                retryCount,
                maxRetries
        );

        // Set correlation and tenant ID if available
        if (correlationId != null) {
            errorEvent.setCorrelationId(correlationId);
        }
        if (tenantId != null) {
            errorEvent.setTenantId(tenantId);
        }
        if (originalPayload != null) {
            errorEvent.setOriginalPayload(ByteBuffer.wrap(originalPayload));
        }

        Message<ErrorEvent> message = MessageBuilder
                .withPayload(errorEvent)
                .setHeader(KafkaHeaders.TOPIC, errorEventTopic)
                .setHeader("kafka_messageKey", originalEventId)
                .build();

        kafkaTemplate.send(message);

        log.info("Published error event to topic: {}, errorType: {}, originalEventId: {}",
                errorEventTopic, errorType, originalEventId);
    }

    /**
     * Publish to dead-letter queue
     */
    public void publishToDLQ(
            String topicName,
            String originalEventId,
            String sourceService,
            int partition,
            long offset,
            ErrorType errorType,
            Throwable exception,
            int retryCount,
            int maxRetries,
            String correlationId,
            String tenantId,
            byte[] originalPayload) {

        String dlqTopic = topicName + ".dlq";

        ErrorEvent errorEvent = EventEnvelopeFactory.createErrorEvent(
                originalEventId,
                sourceService,
                topicName,
                partition,
                offset,
                errorType,
                exception,
                retryCount,
                maxRetries
        );

        if (correlationId != null) {
            errorEvent.setCorrelationId(correlationId);
        }
        if (tenantId != null) {
            errorEvent.setTenantId(tenantId);
        }
        if (originalPayload != null) {
            errorEvent.setOriginalPayload(ByteBuffer.wrap(originalPayload));
        }

        Message<ErrorEvent> message = MessageBuilder
                .withPayload(errorEvent)
                .setHeader(KafkaHeaders.TOPIC, dlqTopic)
                .setHeader("kafka_messageKey", originalEventId)
                .build();

        kafkaTemplate.send(message);

        log.warn("Published error event to DLQ topic: {}, errorType: {}, originalEventId: {}, retryCount: {}/{}",
                dlqTopic, errorType, originalEventId, retryCount, maxRetries);
    }
}


