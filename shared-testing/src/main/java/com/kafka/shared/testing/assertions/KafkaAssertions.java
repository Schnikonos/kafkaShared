package com.kafka.shared.testing.assertions;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Custom assertions for Kafka message testing
 */
public class KafkaAssertions {

    /**
     * Assert that a message was published to a specific topic
     */
    public static void assertMessagePublished(
            Consumer<String, ?> consumer,
            String topic,
            String expectedKey,
            long timeoutMs) {

        ConsumerRecord<String, ?> record = KafkaTestUtils.getSingleRecord(consumer, topic, Duration.ofMillis(timeoutMs));
        assertNotNull(record, "No message found in topic: " + topic);
        assertEquals(expectedKey, record.key(), "Message key mismatch");
    }

    /**
     * Assert message count in topic
     */
    public static void assertMessageCount(
            Consumer<String, ?> consumer,
            String topic,
            int expectedCount,
            long timeoutMs) {

        long endTime = System.currentTimeMillis() + timeoutMs;
        int count = 0;

        while (System.currentTimeMillis() < endTime) {
            var records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(1));
            count += records.count();

            if (count >= expectedCount) {
                break;
            }
        }

        assertEquals(expectedCount, count,
            "Expected " + expectedCount + " messages but got " + count);
    }

    /**
     * Assert that consumer has committed offset
     */
    public static void assertConsumerCommitted(
            Consumer<String, ?> consumer,
            String topic,
            int partition,
            long expectedOffset) {

        var position = consumer.position(new org.apache.kafka.common.TopicPartition(topic, partition));
        assertEquals(expectedOffset, position,
            "Consumer offset mismatch for " + topic + "-" + partition);
    }

    /**
     * Assert consumer group lag
     */
    public static void assertConsumerLag(
            Consumer<String, ?> consumer,
            String topic,
            int partition,
            long maxAcceptableLag) {

        var tp = new org.apache.kafka.common.TopicPartition(topic, partition);
        var position = consumer.position(tp);
        consumer.seekToEnd(java.util.Collections.singleton(tp));
        var endOffset = consumer.position(tp);
        long lag = endOffset - position;

        assertTrue(lag <= maxAcceptableLag,
            "Consumer lag " + lag + " exceeds maximum acceptable lag " + maxAcceptableLag);
    }

    /**
     * Assert message contains expected payload value
     */
    public static void assertMessagePayload(
            ConsumerRecord<String, String> record,
            String expectedPayloadSubstring) {

        assertNotNull(record, "ConsumerRecord is null");
        assertNotNull(record.value(), "Message payload is null");
        assertTrue(record.value().contains(expectedPayloadSubstring),
            "Message payload does not contain expected substring: " + expectedPayloadSubstring);
    }

    /**
     * Assert message timestamp is recent
     */
    public static void assertMessageTimestampRecent(
            ConsumerRecord<?, ?> record,
            long maxAgeMs) {

        long messageAge = System.currentTimeMillis() - record.timestamp();
        assertTrue(messageAge <= maxAgeMs,
            "Message age " + messageAge + "ms exceeds maximum " + maxAgeMs + "ms");
    }

    /**
     * Assert message has expected partition
     */
    public static void assertMessagePartition(
            ConsumerRecord<?, ?> record,
            int expectedPartition) {

        assertEquals(expectedPartition, record.partition(),
            "Message partition mismatch");
    }

    /**
     * Assert message has expected key
     */
    public static void assertMessageKey(
            ConsumerRecord<String, ?> record,
            String expectedKey) {

        assertEquals(expectedKey, record.key(),
            "Message key mismatch");
    }
}

