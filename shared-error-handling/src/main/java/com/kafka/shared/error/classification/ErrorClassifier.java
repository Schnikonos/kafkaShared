package com.kafka.shared.error.classification;

import org.apache.kafka.common.KafkaException;

/**
 * Classify exceptions into error types
 */
public class ErrorClassifier {

    /**
     * Classify an exception into error classification
     */
    public static ErrorClassification classify(Throwable exception) {
        if (isKafkaTechnicalError(exception)) {
            return ErrorClassification.KAFKA_TECHNICAL_ERROR;
        } else if (isTechnicalError(exception)) {
            return ErrorClassification.TECHNICAL_ERROR;
        } else {
            return ErrorClassification.BUSINESS_ERROR;
        }
    }

    /**
     * Check if exception is a Kafka technical error
     */
    private static boolean isKafkaTechnicalError(Throwable exception) {
        return exception instanceof KafkaException
                || exception.getCause() instanceof KafkaException
                || exception.getClass().getName().contains("Kafka");
    }

    /**
     * Check if exception is a technical error (NullPointerException, IllegalStateException, etc.)
     */
    private static boolean isTechnicalError(Throwable exception) {
        return exception instanceof NullPointerException
                || exception instanceof IllegalStateException
                || exception instanceof IllegalArgumentException
                || exception instanceof RuntimeException
                || exception.getCause() != null && isTechnicalError(exception.getCause());
    }
}

