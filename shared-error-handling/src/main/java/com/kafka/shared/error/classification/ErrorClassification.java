package com.kafka.shared.error.classification;

/**
 * Classification for error types
 */
public enum ErrorClassification {
    /**
     * Business logic errors - recoverable by replaying
     */
    BUSINESS_ERROR,

    /**
     * Technical errors in application logic - may be recoverable by retrying
     */
    TECHNICAL_ERROR,

    /**
     * Kafka infrastructure errors - transient
     */
    KAFKA_TECHNICAL_ERROR;

    /**
     * Determine if error is retryable
     */
    public boolean isRetryable() {
        return this == KAFKA_TECHNICAL_ERROR || this == TECHNICAL_ERROR;
    }

    /**
     * Determine if error should go to DLQ
     */
    public boolean shouldGoDLQ() {
        return true; // All errors go to DLQ after retries exhausted
    }
}

