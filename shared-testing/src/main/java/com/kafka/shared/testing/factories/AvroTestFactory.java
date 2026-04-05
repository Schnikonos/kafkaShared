package com.kafka.shared.testing.factories;

import com.kafka.shared.messaging.avro.EventMetadata;
import com.kafka.shared.messaging.avro.SchemaVersion;
import org.apache.avro.generic.GenericRecord;

import java.util.UUID;

/**
 * Factory for creating test Avro objects
 */
public class AvroTestFactory {

    /**
     * Create a test EventMetadata
     */
    public static EventMetadata createTestEventMetadata() {
        return createTestEventMetadata("TestEvent", "test-service");
    }

    /**
     * Create a test EventMetadata with custom event type and source
     */
    public static EventMetadata createTestEventMetadata(String eventType, String source) {
        return createTestEventMetadata(eventType, source, 1, 0);
    }

    /**
     * Create a test EventMetadata with schema version
     */
    public static EventMetadata createTestEventMetadata(String eventType, String source, int majorVersion, int minorVersion) {
        return EventMetadata.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setEventType(eventType)
                .setSource(source)
                .setTimestamp(System.currentTimeMillis())
                .setCorrelationId(UUID.randomUUID().toString())
                .setTraceId(UUID.randomUUID().toString())
                .setSpanId(UUID.randomUUID().toString())
                .setTenantId("test-tenant-" + UUID.randomUUID().toString().substring(0, 8))
                .setVersion(SchemaVersion.newBuilder()
                        .setMajor(majorVersion)
                        .setMinor(minorVersion)
                        .build())
                .build();
    }

    /**
     * Create a GenericRecord for testing custom events
     */
    public static GenericRecord createTestGenericRecord(String name, String eventType, String source) {
        // This would be implemented by the consuming application
        // with their custom event schema
        return null;
    }
}

