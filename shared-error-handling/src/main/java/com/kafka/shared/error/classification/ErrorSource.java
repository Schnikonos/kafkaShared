package com.kafka.shared.error.classification;

/**
 * Identifies where in the message processing pipeline an error occurred.
 * This distinction is critical for determining the appropriate retry strategy.
 *
 * @since 1.0.0
 */
public enum ErrorSource {
    /**
     * Error occurred BEFORE message processing (deserialization, validation, etc.)
     * <p>
     * Examples:
     * - Avro deserialization failure
     * - Message format validation failure
     * - Message header missing/invalid
     * </p>
     *
     * <p>
     * Retry Strategy: SAFE to retry with exponential backoff
     * - Message was never processed, only validation failed
     * - Retry may succeed if Kafka/network recovers
     * - No risk of duplicate mutations
     * </p>
     */
    CONSUMER_KAFKA,

    /**
     * Error occurred DURING message processing in the business logic/processor function
     * <p>
     * Examples:
     * - NullPointerException in processor
     * - Database connection failure during INSERT
     * - Third-party API timeout
     * - Business validation rejection
     * </p>
     *
     * <p>
     * Retry Strategy: ONLY safe if processor is @Idempotent
     * - Message may have been partially processed
     * - Blind retry risks duplicate mutations (duplicate orders, payments, etc.)
     * - If processor is NOT idempotent, must go to DLQ for manual intervention
     * - If processor IS idempotent, can retry with backoff
     * </p>
     */
    PROCESSOR,

    /**
     * Error occurred AFTER successful processing (error event publishing failure)
     * <p>
     * Examples:
     * - Failure to publish error event to Kafka
     * - Failure to publish metrics/traces
     * - Failure to commit offset
     * </p>
     *
     * <p>
     * Retry Strategy: CANNOT retry processor; needs separate async mechanism
     * - Message was successfully processed locally
     * - Re-running processor would cause duplicate mutations
     * - Error event must be persisted locally and retried asynchronously
     * - Or: Use saga/compensation pattern to handle partial failures
     * </p>
     */
    PRODUCER_KAFKA;

    /**
     * Determine if retry should re-execute the processor function
     *
     * @return true if error occurred before/during processing (can re-execute)
     */
    public boolean shouldRetryProcessor() {
        return this == CONSUMER_KAFKA || this == PROCESSOR;
    }

    /**
     * Determine if error occurred after successful processing
     *
     * @return true if error occurred in producer phase
     */
    public boolean isProducerError() {
        return this == PRODUCER_KAFKA;
    }
}

