package com.kafka.shared.observability.tracing;

import io.opentelemetry.api.baggage.Baggage;
import io.opentelemetry.api.trace.Tracer;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

/**
 * OpenTelemetry tracing utilities for Kafka messages
 */
@Component
public class KafkaTracingService {

    private final Tracer tracer;

    public KafkaTracingService(Tracer tracer) {
        this.tracer = tracer;
    }

    /**
     * Extract trace context from Kafka message headers (W3C Trace Context format)
     * Headers should be: traceparent: version-trace-id-span-id-trace-flags
     */
    public static String extractTraceId(Message<?> message) {
        Object traceparent = message.getHeaders().get("traceparent");
        if (traceparent != null) {
            String[] parts = traceparent.toString().split("-");
            if (parts.length >= 3) {
                return parts[1]; // trace-id
            }
        }
        return null;
    }

    /**
     * Extract span context from Kafka message headers
     */
    public static String extractSpanId(Message<?> message) {
        Object traceparent = message.getHeaders().get("traceparent");
        if (traceparent != null) {
            String[] parts = traceparent.toString().split("-");
            if (parts.length >= 4) {
                return parts[2]; // parent-id
            }
        }
        return null;
    }

    /**
     * Inject trace context into baggage for downstream propagation
     */
    public void injectTraceContextBaggage(String traceId, String spanId, String correlationId) {
        Baggage baggage = Baggage.current();
        if (traceId != null) {
            baggage = baggage.toBuilder()
                    .put("traceId", traceId)
                    .build();
        }
        if (spanId != null) {
            baggage = baggage.toBuilder()
                    .put("spanId", spanId)
                    .build();
        }
        if (correlationId != null) {
            baggage = baggage.toBuilder()
                    .put("correlationId", correlationId)
                    .build();
        }
    }

    /**
     * Get tracer for creating spans
     */
    public Tracer getTracer() {
        return tracer;
    }
}

