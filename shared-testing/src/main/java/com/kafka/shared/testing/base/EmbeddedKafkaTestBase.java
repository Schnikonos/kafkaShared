package com.kafka.shared.testing.base;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

/**
 * Base test class for Kafka integration tests using embedded Kafka
 */
@SpringBootTest
@EmbeddedKafka(
    partitions = 1,
    brokerProperties = {
        "listeners=PLAINTEXT://localhost:0",
        "port=0"
    }
)
@ActiveProfiles("test")
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "kafka.shared.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
public abstract class EmbeddedKafkaTestBase {

    /**
     * Override this method to set up test-specific configurations
     */
    protected void setUp() {
        // To be overridden by subclasses
    }

    /**
     * Override this method for test-specific teardown
     */
    protected void tearDown() {
        // To be overridden by subclasses
    }
}

