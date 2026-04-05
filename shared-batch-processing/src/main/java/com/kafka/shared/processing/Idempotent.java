package com.kafka.shared.processing;

import java.lang.annotation.*;

/**
 * Marks a processor function as idempotent, meaning it is safe to call multiple times
 * with the same input without causing duplicate side effects.
 *
 * <p>
 * When a processor is marked @Idempotent, the framework can safely retry the message
 * processing without risk of duplicate mutations (duplicate database records, payments, etc.).
 * </p>
 *
 * <p>
 * Example of idempotent processor:
 * <pre>
 * &#64;Idempotent
 * public void processOrder(Message&lt;Order&gt; message) {
 *     Order order = message.getPayload();
 *     String idempotencyKey = order.getCorrelationId() + "-" + order.getEventId();
 *
 *     // Check if already processed
 *     if (orderStore.exists(idempotencyKey)) {
 *         return; // Idempotent: safe to call again
 *     }
 *
 *     // Create order (only first time)
 *     orderStore.create(order, idempotencyKey);
 * }
 * </pre>
 * </p>
 *
 * <p>
 * Without @Idempotent marker:
 * - Processor will NOT be retried on PROCESSOR errors
 * - Will go to DLQ for manual investigation
 * - This is safer than risking duplicates
 * </p>
 *
 * @since 1.0.0
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Idempotent {
    /**
     * Optional description of the idempotency mechanism
     */
    String value() default "";
}

