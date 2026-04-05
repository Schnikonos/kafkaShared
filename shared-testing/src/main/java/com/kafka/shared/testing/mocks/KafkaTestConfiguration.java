package com.kafka.shared.testing.mocks;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.KafkaTemplate;

import static org.mockito.Mockito.mock;

/**
 * Test configuration for mocking Kafka dependencies
 */
@TestConfiguration
public class KafkaTestConfiguration {

    /**
     * Provide a mock KafkaTemplate for testing
     */
    @Bean
    @Primary
    public KafkaTemplate<String, Object> mockKafkaTemplate() {
        return mock(KafkaTemplate.class);
    }
}

