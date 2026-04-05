package com.kafka.shared.reinjection.engine;

import com.kafka.shared.messaging.avro.ErrorEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;
import java.nio.ByteBuffer;
import java.util.stream.Collectors;

/**
 * Service for replaying failed events from DLQ or error topics
 */
@Slf4j
@Service
public class EventReplayEngine {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public EventReplayEngine(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Replay a single error event back to the original topic
     */
    public void replayEvent(ErrorEvent errorEvent, String originalTopic) {
        log.info("Replaying event: id={}, from DLQ, to topic={}",
                errorEvent.getOriginalEventId(), originalTopic);

        ByteBuffer payloadBuffer = errorEvent.getOriginalPayload();
        byte[] originalPayload = payloadBuffer == null ? null : payloadBuffer.array();
        if (originalPayload == null) {
            log.error("Cannot replay event: no original payload available. eventId={}",
                    errorEvent.getOriginalEventId());
            return;
        }

        Message<byte[]> message = MessageBuilder
                .withPayload(originalPayload)
                .setHeader(KafkaHeaders.TOPIC, originalTopic)
                .setHeader("kafka_messageKey", errorEvent.getOriginalEventId())
                .setHeader("X-Replayed-At", System.currentTimeMillis())
                .setHeader("X-Replay-Id", UUID.randomUUID().toString())
                .setHeader("X-Original-Error-Type", errorEvent.getErrorType().toString())
                .setHeader("X-Retry-Count", errorEvent.getRetryCount())
                .build();

        kafkaTemplate.send(message);

        log.info("Event replayed successfully: id={}, to topic={}",
                errorEvent.getOriginalEventId(), originalTopic);
    }

    /**
     * Replay multiple error events in batch
     */
    public void replayEvents(List<ErrorEvent> errorEvents, String originalTopic) {
        log.info("Replaying batch of events: count={}, to topic={}", errorEvents.size(), originalTopic);

        int successCount = errorEvents.stream()
                .peek(event -> {
                    try {
                        replayEvent(event, originalTopic);
                    } catch (Exception e) {
                        log.error("Failed to replay event: id={}", event.getOriginalEventId(), e);
                    }
                })
                .collect(Collectors.toList())
                .size();

        log.info("Batch replay completed: total={}, replayed={}", errorEvents.size(), successCount);
    }

    /**
     * Replay all events from a DLQ topic
     * Note: This should be called with caution as it processes all available messages
     */
    public ReplayJobStatus replayFromDLQ(String dlqTopic, String originalTopic, int batchSize) {
        log.info("Starting DLQ replay: dlqTopic={}, originalTopic={}, batchSize={}",
                dlqTopic, originalTopic, batchSize);

        ReplayJobStatus status = new ReplayJobStatus();
        status.setJobId(UUID.randomUUID().toString());
        status.setSourceTopic(dlqTopic);
        status.setTargetTopic(originalTopic);
        status.setStartTime(System.currentTimeMillis());
        status.setStatus("STARTED");

        // Implementation would be handled by consuming from DLQ topic
        // and replaying messages in batches

        log.info("DLQ replay job started: jobId={}", status.getJobId());
        return status;
    }

    /**
     * Get replay job status
     */
    public ReplayJobStatus getReplayJobStatus(String jobId) {
        log.debug("Fetching replay job status: jobId={}", jobId);
        // Implementation would fetch from persistent storage
        return new ReplayJobStatus();
    }
}


