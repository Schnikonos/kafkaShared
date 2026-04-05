package com.kafka.shared.logging;

import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.AbstractMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Standardized structured logger for Kafka framework events.
 *
 * <p>
 * Format: [Service][Label][Status] Message - key1=value1 key2=value2
 * </p>
 *
 * <p>
 * Example: [KafkaMessageBatchProcessor][ProcessMessage][Start] processing message - id=msg-123 topic=orders
 * </p>
 *
 * <p>
 * Automatically includes MDC context (if available):
 * - localId: Instance identifier
 * - traceId: Distributed trace ID
 * - correlationId: Business correlation
 * - tenantId: Multi-tenant context
 * - topic: Kafka topic
 * - offset: Message offset
 * </p>
 *
 * <p>
 * <strong>EXTENDING WITH CUSTOM TAGS:</strong>
 * Subclass this logger and override {@link #addMDCContext(StringBuilder)} to add custom fields:
 * <pre>
 * public class CustomStructuredLogger extends StructuredLogger {
 *     public CustomStructuredLogger(Class<?> clazz) {
 *         super(clazz);
 *     }
 *
 *     protected void addMDCContext(StringBuilder sb) {
 *         // Call parent to include standard fields
 *         super.addMDCContext(sb);
 *
 *         // Add your custom tags
 *         String customerId = MDC.get("customerId");
 *         String environment = MDC.get("environment");
 *         if (customerId != null) {
 *             sb.append("customerId=").append(customerId).append(" ");
 *         }
 *         if (environment != null) {
 *             sb.append("environment=").append(environment).append(" ");
 *         }
 *     }
 * }
 * </pre>
 * </p>
 */
public class StructuredLogger {

    private final Logger logger;
    private final String service;

    public StructuredLogger(String service) {
        this.logger = LoggerFactory.getLogger(service);
        this.service = service;
    }

    public StructuredLogger(Class<?> clazz) {
        this(clazz.getSimpleName());
    }

    /**
     * Log at INFO level with standardized format
     *
     * @param label  Event label (e.g., "ProcessMessage", "Batch", "Error")
     * @param status Event status (e.g., "Start", "Success", "Failed")
     * @param message Event message
     * @param fields Key-value pairs for structured data
     */
    public void info(String label, String status, String message, Map.Entry<String, Object>... fields) {
        log(Level.INFO, label, status, message, null, fields);
    }

    /**
     * Log at INFO level with exception
     */
    public void info(String label, String status, String message, Throwable exception, Map.Entry<String, Object>... fields) {
        log(Level.INFO, label, status, message, exception, fields);
    }

    /**
     * Log at WARN level with standardized format
     */
    public void warn(String label, String status, String message, Map.Entry<String, Object>... fields) {
        log(Level.WARN, label, status, message, null, fields);
    }

    /**
     * Log at WARN level with exception
     */
    public void warn(String label, String status, String message, Throwable exception, Map.Entry<String, Object>... fields) {
        log(Level.WARN, label, status, message, exception, fields);
    }

    /**
     * Log at ERROR level with standardized format
     */
    public void error(String label, String status, String message, Map.Entry<String, Object>... fields) {
        log(Level.ERROR, label, status, message, null, fields);
    }

    /**
     * Log at DEBUG level with standardized format
     */
    public void debug(String label, String status, String message, Map.Entry<String, Object>... fields) {
        log(Level.DEBUG, label, status, message, null, fields);
    }

    /**
     * Log at DEBUG level with exception
     */
    public void debug(String label, String status, String message, Throwable exception, Map.Entry<String, Object>... fields) {
        log(Level.DEBUG, label, status, message, exception, fields);
    }

    /**
     * Log at TRACE level with standardized format
     */
    public void trace(String label, String status, String message, Map.Entry<String, Object>... fields) {
        log(Level.TRACE, label, status, message, null, fields);
    }

    /**
     * Log at TRACE level with exception
     */
    public void trace(String label, String status, String message, Throwable exception, Map.Entry<String, Object>... fields) {
        log(Level.TRACE, label, status, message, exception, fields);
    }

    /**
     * Generic log method
     *
     * @param level Logging level
     * @param label Event label
     * @param status Event status
     * @param message Event message
     * @param exception Optional exception
     * @param fields Key-value pairs
     */
    private void log(Level level, String label, String status, String message, Throwable exception, Map.Entry<String, Object>[] fields) {
        // Build the structured fields string with MDC context
        String fieldsStr = buildFieldsString(fields);

        // Build final log message: [Service][Label][Status] message - fields
        String logMessage = String.format("[%s][%s][%s] %s%s",
                service,
                label,
                status,
                message,
                fieldsStr.isEmpty() ? "" : " - " + fieldsStr);

        // Log at appropriate level
        switch (level) {
            case INFO:
                if (exception != null) {
                    logger.info(logMessage, exception);
                } else {
                    logger.info(logMessage);
                }
                break;
            case WARN:
                if (exception != null) {
                    logger.warn(logMessage, exception);
                } else {
                    logger.warn(logMessage);
                }
                break;
            case ERROR:
                if (exception != null) {
                    logger.error(logMessage, exception);
                } else {
                    logger.error(logMessage);
                }
                break;
            case DEBUG:
                if (exception != null) {
                    logger.debug(logMessage, exception);
                } else {
                    logger.debug(logMessage);
                }
                break;
            case TRACE:
                if (exception != null) {
                    logger.trace(logMessage, exception);
                } else {
                    logger.trace(logMessage);
                }
                break;
        }
    }

    /**
     * Log with exception
     */
    public void error(String label, String status, String message, Throwable exception, Map.Entry<String, Object>... fields) {
        log(Level.ERROR, label, status, message, exception, fields);
    }

    /**
     * Build key=value string from fields, including MDC context
     */
    private String buildFieldsString(Map.Entry<String, Object>[] fields) {
        StringBuilder sb = new StringBuilder();

        // Add MDC context first (if available)
        addMDCContext(sb);

        // Add provided fields
        if (fields != null && fields.length > 0) {
            for (Map.Entry<String, Object> field : fields) {
                if (sb.length() > 0) {
                    sb.append(" ");
                }
                sb.append(field.getKey()).append("=").append(field.getValue());
            }
        }

        return sb.toString();
    }

    /**
     * Add MDC context to the log fields if available
     * Override this method in subclasses to add custom tags/fields to logs
     */
    protected void addMDCContext(StringBuilder sb) {
        String localId = MDC.get("localId");
        String traceId = MDC.get("traceId");
        String topic = MDC.get("topic");
        String offset = MDC.get("offset");

        if (localId != null) {
            sb.append("localId=").append(localId).append(" ");
        }
        if (traceId != null) {
            sb.append("traceId=").append(traceId).append(" ");
        }
        if (topic != null) {
            sb.append("topic=").append(topic).append(" ");
        }
        if (offset != null) {
            sb.append("offset=").append(offset).append(" ");
        }
    }

    /**
     * Helper method to create Pair (Map.Entry)
     */
    public static Map.Entry<String, Object> pair(String key, Object value) {
        return new AbstractMap.SimpleEntry<>(key, value);
    }

    /**
     * Fluent API for building structured log entries
     */
    @Getter
    public static class StructuredLogEntry {
        private final StructuredLogger logger;
        private final String label;
        private final String status;
        private final String message;
        private final Map<String, Object> fields = new LinkedHashMap<>();
        private Throwable exception;

        public StructuredLogEntry(StructuredLogger logger, String label, String status, String message) {
            this.logger = logger;
            this.label = label;
            this.status = status;
            this.message = message;
        }

        public StructuredLogEntry add(String key, Object value) {
            fields.put(key, value);
            return this;
        }

        public StructuredLogEntry exception(Throwable e) {
            this.exception = e;
            return this;
        }

        public void info() {
            Map.Entry<String, Object>[] fieldArray = fieldsToArray();
            if (exception != null) {
                logger.error(label, status, message, exception, fieldArray);
            } else {
                logger.info(label, status, message, fieldArray);
            }
        }

        public void warn() {
            Map.Entry<String, Object>[] fieldArray = fieldsToArray();
            if (exception != null) {
                logger.error(label, status, message, exception, fieldArray);
            } else {
                logger.warn(label, status, message, fieldArray);
            }
        }

        public void error() {
            Map.Entry<String, Object>[] fieldArray = fieldsToArray();
            if (exception != null) {
                logger.error(label, status, message, exception, fieldArray);
            } else {
                logger.error(label, status, message, fieldArray);
            }
        }

        public void debug() {
            Map.Entry<String, Object>[] fieldArray = fieldsToArray();
            logger.debug(label, status, message, fieldArray);
        }

        @SuppressWarnings("unchecked")
        private Map.Entry<String, Object>[] fieldsToArray() {
            return fields.entrySet().toArray(new Map.Entry[0]);
        }
    }

    private enum Level {
        TRACE, DEBUG, INFO, WARN, ERROR
    }
}


