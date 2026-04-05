package com.kafka.shared.observability.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Kafka metrics collection component
 */
@Slf4j
@Component
public class KafkaMetricsCollector {

    private final MeterRegistry meterRegistry;

    // Counters
    private final Counter messagesConsumedCounter;
    private final Counter messagesProcessedCounter;
    private final Counter messagesErrorCounter;
    private final Counter messagesRetriedCounter;
    private final Counter errorEventsPublishedCounter;

    // Timers
    private final Timer messageProcessingTimer;
    private final Timer batchProcessingTimer;

    public KafkaMetricsCollector(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Initialize counters
        this.messagesConsumedCounter = Counter.builder("kafka.messages.consumed")
                .description("Total Kafka messages consumed")
                .register(meterRegistry);

        this.messagesProcessedCounter = Counter.builder("kafka.messages.processed")
                .description("Total Kafka messages successfully processed")
                .register(meterRegistry);

        this.messagesErrorCounter = Counter.builder("kafka.messages.errors")
                .description("Total Kafka messages failed during processing")
                .register(meterRegistry);

        this.messagesRetriedCounter = Counter.builder("kafka.messages.retried")
                .description("Total Kafka messages retried")
                .register(meterRegistry);

        this.errorEventsPublishedCounter = Counter.builder("kafka.error.events.published")
                .description("Total error events published to error topics")
                .register(meterRegistry);

        // Initialize timers
        this.messageProcessingTimer = Timer.builder("kafka.message.processing.duration")
                .description("Time taken to process a single Kafka message")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);

        this.batchProcessingTimer = Timer.builder("kafka.batch.processing.duration")
                .description("Time taken to process a batch of Kafka messages")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);
    }

    /**
     * Record consumed message
     */
    public void recordMessageConsumed() {
        messagesConsumedCounter.increment();
    }

    /**
     * Record successfully processed message
     */
    public void recordMessageProcessed() {
        messagesProcessedCounter.increment();
    }

    /**
     * Record message processing error
     */
    public void recordMessageError() {
        messagesErrorCounter.increment();
    }

    /**
     * Record message retry
     */
    public void recordMessageRetry() {
        messagesRetriedCounter.increment();
    }

    /**
     * Record error event published
     */
    public void recordErrorEventPublished() {
        errorEventsPublishedCounter.increment();
    }

    /**
     * Record message processing duration
     */
    public void recordMessageProcessingTime(long durationMs) {
        messageProcessingTimer.record(durationMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Record batch processing duration
     */
    public void recordBatchProcessingTime(long durationMs) {
        batchProcessingTimer.record(durationMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Record message processing with timer callback
     */
    public void timeMessageProcessing(Runnable processor) {
        messageProcessingTimer.record(processor);
    }

    /**
     * Record batch processing with timer callback
     */
    public void timeBatchProcessing(Runnable processor) {
        batchProcessingTimer.record(processor);
    }

    /**
     * Get consumer lag gauge (requires consumer implementation)
     */
    public void registerConsumerLagGauge(String topic, String group, long lag) {
        meterRegistry.gauge("kafka.consumer.lag",
                java.util.Arrays.asList(
                        io.micrometer.core.instrument.Tag.of("topic", topic),
                        io.micrometer.core.instrument.Tag.of("group", group)
                ),
                lag, m -> m.doubleValue());
    }

    /**
     * Get error rate gauge
     */
    public double getErrorRate() {
        double errors = messagesErrorCounter.count();
        double processed = messagesProcessedCounter.count();
        if (processed == 0) return 0;
        return errors / (errors + processed);
    }
}

