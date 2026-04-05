package com.kafka.shared.messaging.contracts;

import com.kafka.shared.messaging.avro.ErrorEvent;
import com.kafka.shared.messaging.avro.ErrorType;
import com.kafka.shared.messaging.avro.EventMetadata;
import com.kafka.shared.messaging.avro.SchemaVersion;
import lombok.experimental.UtilityClass;

import java.time.Instant;
import java.util.UUID;

/**
 * Utility class for creating and managing event envelopes
 */
@UtilityClass
public class EventEnvelopeFactory {

    /**
     * Create a new EventMetadata with default values
     */
    public EventMetadata createMetadata(String eventType, String source) {
        return createMetadata(eventType, source, 1, 0);
    }

    /**
     * Create a new EventMetadata with schema version
     */
    public EventMetadata createMetadata(String eventType, String source, int majorVersion, int minorVersion) {
        return EventMetadata.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setEventType(eventType)
                .setSource(source)
                .setTimestamp(System.currentTimeMillis())
                .setCorrelationId(UUID.randomUUID().toString())
                .setTraceId(null)
                .setSpanId(null)
                .setTenantId(null)
                .setVersion(SchemaVersion.newBuilder()
                        .setMajor(majorVersion)
                        .setMinor(minorVersion)
                        .build())
                .build();
    }

    /**
     * Create a new ErrorEvent from an error
     */
    public ErrorEvent createErrorEvent(
            String originalEventId,
            String sourceService,
            String sourceTopic,
            int sourcePartition,
            long sourceOffset,
            ErrorType errorType,
            Throwable exception,
            int retryCount,
            int maxRetries) {

        String stackTrace = exception != null ? getStackTrace(exception) : null;

        return ErrorEvent.newBuilder()
                .setErrorId(UUID.randomUUID().toString())
                .setOriginalEventId(originalEventId)
                .setSourceService(sourceService)
                .setSourceTopic(sourceTopic)
                .setSourcePartition(sourcePartition)
                .setSourceOffset(sourceOffset)
                .setErrorType(errorType)
                .setErrorMessage(exception != null ? exception.getMessage() : "Unknown error")
                .setErrorStackTrace(stackTrace)
                .setRetryCount(retryCount)
                .setMaxRetries(maxRetries)
                .setTimestamp(System.currentTimeMillis())
                .setOriginalPayload(null)
                .setCorrelationId(null)
                .setTenantId(null)
                .build();
    }

    /**
     * Get the stack trace as a string
     */
    private String getStackTrace(Throwable exception) {
        StringBuilder sb = new StringBuilder();
        for (StackTraceElement element : exception.getStackTrace()) {
            sb.append(element).append("\n");
        }
        return sb.toString();
    }
}

