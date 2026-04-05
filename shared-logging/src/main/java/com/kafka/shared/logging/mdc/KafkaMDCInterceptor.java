package com.kafka.shared.logging.mdc;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;

import java.util.UUID;

/**
 * Kafka message interceptor for populating MDC (Mapped Diagnostic Context)
 * with trace, correlation, and tenant information
 */
public class KafkaMDCInterceptor<T> implements AcknowledgingConsumerAwareMessageListener<String, T> {

    /**
     * Instance-level local ID for tracking this consumer instance across logs
     */
    private static final String LOCAL_ID = UUID.randomUUID().toString();

    /**
     * Thread-local to store MDC context enable/disable per method call
     */
    private static final ThreadLocal<Boolean> MDC_ENABLED = ThreadLocal.withInitial(() -> true);

    public static final String LOCAL_ID_KEY = "localId";
    public static final String TRACE_ID = "traceId";
    public static final String SPAN_ID = "spanId";
    public static final String CORRELATION_ID = "correlationId";
    public static final String TENANT_ID = "tenantId";
    public static final String EVENT_ID = "eventId";
    public static final String TOPIC = "topic";
    public static final String PARTITION = "partition";
    public static final String OFFSET = "offset";

    /**
     * Get the local instance ID
     */
    public static String getLocalId() {
        return LOCAL_ID;
    }

    /**
     * Enable MDC population for current thread (default: enabled)
     */
    public static void enable() {
        MDC_ENABLED.set(true);
    }

    /**
     * Disable MDC population for current thread
     */
    public static void disable() {
        MDC_ENABLED.set(false);
    }

    /**
     * Check if MDC is enabled for current thread
     */
    public static boolean isEnabled() {
        return MDC_ENABLED.get();
    }

    /**
     * Reset MDC enable state to default (true)
     */
    public static void resetEnableState() {
        MDC_ENABLED.remove();
    }

    /**
     * Populate MDC from Kafka message headers
     * Respects the thread-local MDC_ENABLED flag
     */
    public static void populateMDC(Message<?> message) {
        if (!isEnabled()) {
            return;
        }

        // Extract headers
        String traceId = extractHeader(message, TRACE_ID);
        String spanId = extractHeader(message, SPAN_ID);
        String correlationId = extractHeader(message, CORRELATION_ID);
        String tenantId = extractHeader(message, TENANT_ID);
        String eventId = extractHeader(message, EVENT_ID);
        String topic = extractHeader(message, KafkaHeaders.RECEIVED_TOPIC);
        String offset = extractHeader(message, KafkaHeaders.OFFSET);

        // Set MDC values - always set localId
        MDC.put(LOCAL_ID_KEY, LOCAL_ID);
        if (traceId != null) MDC.put(TRACE_ID, traceId);
        if (spanId != null) MDC.put(SPAN_ID, spanId);
        if (correlationId != null) MDC.put(CORRELATION_ID, correlationId);
        if (tenantId != null) MDC.put(TENANT_ID, tenantId);
        if (eventId != null) MDC.put(EVENT_ID, eventId);
        if (topic != null) MDC.put(TOPIC, topic);
        if (offset != null) MDC.put(OFFSET, offset);
    }

    /**
     * Clear MDC after processing
     */
    public static void clearMDC() {
        MDC.remove(LOCAL_ID_KEY);
        MDC.remove(TRACE_ID);
        MDC.remove(SPAN_ID);
        MDC.remove(CORRELATION_ID);
        MDC.remove(TENANT_ID);
        MDC.remove(EVENT_ID);
        MDC.remove(TOPIC);
        MDC.remove(PARTITION);
        MDC.remove(OFFSET);
    }

    /**
     * Extract header value safely
     */
    private static String extractHeader(Message<?> message, String headerName) {
        Object headerValue = message.getHeaders().get(headerName);
        return headerValue != null ? headerValue.toString() : null;
    }

    @Override
    public void onMessage(ConsumerRecord<String, T> data, Acknowledgment acknowledgment, Consumer<?, ?> consumer) {
        if (!isEnabled()) {
            return;
        }

        // Set local ID first
        MDC.put(LOCAL_ID_KEY, LOCAL_ID);

        // Extract message headers for MDC
        data.headers().forEach(header -> {
            String value = new String(header.value());
            MDC.put(header.key(), value);
        });

        // Add standard fields
        MDC.put(TOPIC, data.topic());
        MDC.put(PARTITION, String.valueOf(data.partition()));
        MDC.put(OFFSET, String.valueOf(data.offset()));

        try {
            // Processing will be done by the actual listener
        } finally {
            clearMDC();
        }
    }
}

