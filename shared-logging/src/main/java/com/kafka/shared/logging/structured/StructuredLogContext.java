package com.kafka.shared.logging.structured;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.HashMap;
import java.util.Map;

/**
 * Structured log context for Kafka message processing
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StructuredLogContext {
    private String eventId;
    private String correlationId;
    private String traceId;
    private String spanId;
    private String tenantId;
    private String topic;
    private Integer partition;
    private Long offset;
    private String operation;
    private Long startTimeMs;
    private Long endTimeMs;
    private String status;
    private String errorMessage;
    private String errorType;

    /**
     * Convert to map for structured logging
     */
    public Map<String, Object> toMap() {
        Map<String, Object> map = new HashMap<>();
        if (eventId != null) map.put("eventId", eventId);
        if (correlationId != null) map.put("correlationId", correlationId);
        if (traceId != null) map.put("traceId", traceId);
        if (spanId != null) map.put("spanId", spanId);
        if (tenantId != null) map.put("tenantId", tenantId);
        if (topic != null) map.put("topic", topic);
        if (partition != null) map.put("partition", partition);
        if (offset != null) map.put("offset", offset);
        if (operation != null) map.put("operation", operation);
        if (status != null) map.put("status", status);
        if (startTimeMs != null && endTimeMs != null) {
            map.put("durationMs", endTimeMs - startTimeMs);
        }
        if (errorMessage != null) map.put("errorMessage", errorMessage);
        if (errorType != null) map.put("errorType", errorType);
        return map;
    }
}

