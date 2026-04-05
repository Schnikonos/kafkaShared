# Kafka Shared Library

A production-ready Spring Boot shared library for building Kafka-driven microservices with enterprise-grade features including centralized error handling, batch processing, observability, and event replay capabilities.

## Project Structure

```
kafka-shared-parent/
├── shared-messaging/          - Event contracts & Avro schemas (EventMetadata, ErrorEvent)
├── shared-kafka-config/       - Auto-configuration & producer/consumer factories
├── shared-error-handling/     - Error classification & DLQ routing
├── shared-reinjection/        - Replay engine & actuator endpoints
├── shared-logging/            - MDC interceptors & structured logging
├── shared-observability/      - Micrometer metrics & OpenTelemetry tracing
├── shared-batch-processing/   - Parallel processing utilities with `processKafka()` method
└── shared-testing/            - Test base classes, factories & assertions
```

## Features

### 🎯 Core Messaging (`shared-messaging`)
- **EventMetadata**: Shared Avro schema containing:
  - Event ID, type, source, timestamp
  - Correlation ID & distributed trace IDs
  - Tenant ID for multi-tenancy
  - Schema versioning
- **ErrorEvent**: Standard contract for error routing with retry tracking
- Applications implement their own event schemas by composing metadata + custom payload

### ⚙️ Configuration (`shared-kafka-config`)
- **Auto-configuration** for producer and consumer factories
- **ConfigurationProperties** for customization via `application.yml`
- Consumer auto-commit **disabled by default** (manual commit required)
- Configurable producer settings: acks, compression, batch size, linger time
- Consumer settings: group ID, timeouts, offset reset behavior

### 🚨 Error Handling (`shared-error-handling`)
- **ErrorClassifier**: Categorizes exceptions into:
  - `BUSINESS_ERROR`: Logic errors (replayed as-is)
  - `TECHNICAL_ERROR`: Application technical issues
  - `KAFKA_TECHNICAL_ERROR`: Transient Kafka infrastructure errors
- **ErrorEventPublisher**: Routes errors to:
  - Error event topic (`{topic}.error-events`)
  - Dead-letter queue (`{topic}.dlq`)
- Retry logic with exponential backoff for Kafka errors
- Original event payload preservation for audit trails

### ⚡ Batch Processing (`shared-batch-processing`)
- **KafkaMessageBatchProcessor**: High-performance parallel batch consumption
- **KafkaMessageConsumer**: Helper for graceful shutdown and maintenance mode
- **OffsetTracker**: Prevents duplicate message processing with parallel batches
- **Key features**:
  - `processKafka()` method wrapping try-catch, logging, commit, and error handling
  - Parallel processing by partition key (preserves order within key-groups)
  - Configurable parallelism level
  - Comprehensive error logging with elapsed time tracking
  - Automatic error event publishing on failure
  - Intelligent retry logic based on error source (consumer vs processor vs producer)
  - **@Idempotent annotation** for safe processor retries
  - **Graceful shutdown**: Wait X seconds for current batch to complete before stopping
  - **Maintenance mode**: Pause new message consumption while completing current batch
  - **Offset tracking**: Prevents duplicate processing even with parallel batch failures

Example usage:
```java
processor.processKafka(message, this::handleBusinessLogic, "my-topic", acknowledgment, 0);
```

See **[CONSUMER_GUIDE.md](shared-batch-processing/CONSUMER_GUIDE.md)** for detailed consumer implementation guide with graceful shutdown, maintenance mode, and duplicate prevention strategies.

The method handles:
1. Log message start with metadata
2. Execute business logic
3. Commit on success
4. Log completion with elapsed time
5. On error:
   - Classify error type and source
   - Log with error classification and elapsed time
   - **Consumer-side errors** (deserialization): Retry with exponential backoff
   - **Processor errors** (if @Idempotent): Retry with exponential backoff
   - **Processor errors** (if NOT @Idempotent): Publish to error-event topic (safe default)
   - **Producer errors** (error publishing failure): Log & commit (prevents duplicates)

### 📝 Logging (`shared-logging`)
- **KafkaMDCInterceptor**: Populates MDC with:
  - `traceId`, `spanId` (distributed tracing)
  - `correlationId`, `tenantId` (business context)
  - `eventId`, `topic`, `partition`, `offset` (Kafka metadata)
- **Structured logging** configuration with Logback
- Optional JSON logging for log aggregation (ELK stack, Datadog, etc.)
- Rolling file appenders with configurable retention

### 📊 Observability (`shared-observability`)
- **KafkaMetricsCollector**: Micrometer metrics for:
  - Messages consumed/processed/errored/retried
  - Error events published
  - Message processing duration (p50, p95, p99)
  - Batch processing duration
  - Consumer lag tracking
- **KafkaTracingService**: OpenTelemetry integration
  - W3C Trace Context extraction from Kafka headers
  - Baggage propagation for downstream services
  - Span creation utilities

Metrics exposed via Prometheus at `/actuator/prometheus`

### 🔄 Event Replay (`shared-reinjection`)
- **EventReplayEngine**: Replay failed events from DLQ/error topics
  - Single event or batch replay
  - Preserves original payload
  - Tracks replay metadata (replay ID, timestamp, original error type)
- **KafkaReplayActuatorEndpoint**: REST API for replay operations
  - `POST /actuator/kafka/replay?dlqTopic=...&originalTopic=...&batchSize=100`
  - `GET /actuator/kafka/replay?jobId=...` for status tracking

### 🧪 Testing (`shared-testing`)
- **EmbeddedKafkaTestBase**: Spring Boot test with embedded Kafka
- **AvroTestFactory**: Creates test EventMetadata and custom events
- **KafkaAssertions**: Verify message publishing, commits, consumer lag
- **KafkaTestConfiguration**: Mock Kafka templates for unit tests

## ⚠️ CRITICAL: Idempotency Requirement

**All processor functions MUST be designed with idempotency in mind.** This is critical for reliable message processing with retries.

### What is Idempotency?

A function is idempotent if calling it multiple times with the same input produces the same result as calling it once. No duplicate side effects.

### Why It Matters

```
Scenario: Non-idempotent processor
1. Message: "Create order for $100"
2. First attempt: INSERT INTO orders → SUCCESS
3. Error occurs while publishing error event
4. Consumer restarts, message reprocessed
5. Second attempt: INSERT INTO orders → DUPLICATE ORDER!
6. Now customer has 2 charges of $100
```

### How to Achieve Idempotency

**Option 1: Use @Idempotent Marker (Recommended)**

```java
@Service
public class OrderConsumer {
    @Autowired
    private OrderRepository orderRepository;
    
    @Autowired
    private IdempotencyKeyStore idempotencyKeyStore;
    
    @KafkaListener(topics = "orders-topic")
    public void consume(Message<Order> message, Acknowledgment ack) {
        processor.processKafka(
            message,
            this::handleOrder,  // Must be marked @Idempotent
            "orders-topic",
            ack,
            0
        );
    }
    
    @Idempotent("Check idempotency key before creating order")
    private void handleOrder(Message<Order> message) {
        Order order = (Order) message.getPayload();
        String idempotencyKey = order.getCorrelationId() + "-" + order.getEventId();
        
        // If already processed, skip
        if (idempotencyKeyStore.exists(idempotencyKey)) {
            log.info("Order already processed: {}", idempotencyKey);
            return;
        }
        
        // Create order (first time only)
        orderRepository.save(order);
        idempotencyKeyStore.record(idempotencyKey);
    }
}
```

**Option 2: Database Unique Constraint**

```java
@Idempotent("Unique constraint on correlationId")
private void handleOrder(Message<Order> message) {
    Order order = (Order) message.getPayload();
    order.setIdempotencyKey(order.getCorrelationId() + "-" + order.getEventId());
    
    try {
        // Database unique constraint prevents duplicates
        orderRepository.save(order);
    } catch (DataIntegrityViolationException e) {
        // Already saved - this is safe to ignore
        log.info("Order already exists: {}", order.getIdempotencyKey());
    }
}
```

**Option 3: Separate Transaction Layer**

```java
@Idempotent("Transaction log ensures exactly-once semantics")
private void handleOrder(Message<Order> message) {
    Order order = (Order) message.getPayload();
    String txId = order.getCorrelationId() + "-" + order.getEventId();
    
    // Check transaction log first
    if (transactionLog.hasBeenProcessed(txId)) {
        return;  // Already processed - safe to skip
    }
    
    // Process
    orderRepository.save(order);
    
    // Record in transaction log
    transactionLog.record(txId);
}
```

### When NOT to Use @Idempotent

If your processor CANNOT be made idempotent:

```java
// DON'T mark with @Idempotent if you can't safely retry
private void handleWebhookCall(Message<Event> message) {
    // This sends data to external API - NOT idempotent if API is stateful
    externalApi.sendEvent(message.getPayload());
    // Without @Idempotent, framework won't retry on PROCESSOR errors
    // Message goes to DLQ for manual investigation
}
```

### Retry Behavior

| Scenario | Has @Idempotent? | Framework Retries? | Result |
|----------|------------------|--------------------|--------|
| Deserialization error | N/A | ✓ Yes | Retries message parsing |
| Processor NullPointerException | ✓ Yes | ✓ Yes | Retries processor function |
| Processor NullPointerException | ✗ No | ✗ No | Goes to DLQ (safe default) |
| Third-party API timeout | ✓ Yes | ✓ Yes | May cause duplicate calls! ⚠️ |
| Third-party API timeout | ✗ No | ✗ No | Goes to DLQ for manual review |



### Configuration

Add to `application.yml`:
```yaml
kafka:
  shared:
    bootstrap-servers: localhost:9092
    security-protocol: PLAINTEXT
    producer:
      retries: 3
      acks: all
      compression-type: snappy
    consumer:
      group-id: my-service-group
      auto-commit: false  # Manual commit required
      max-poll-records: 500
    topics:
      replication-factor: 3
      partitions: 3
      retention-ms: 604800000  # 7 days
```

### Producer

```java
@Service
public class EventPublisher {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    
    public void publishEvent(MyEvent event) {
        EventMetadata metadata = EventEnvelopeFactory.createMetadata("MyEventType", "my-service");
        
        Message<MyEvent> message = MessageBuilder
            .withPayload(event)
            .setHeader("eventId", metadata.getEventId())
            .setHeader("correlationId", metadata.getCorrelationId())
            .setHeader("traceId", metadata.getTraceId())
            .build();
            
        kafkaTemplate.send("my-events-topic", metadata.getEventId(), message);
    }
}
```

### Consumer with Batch Processing

```java
@Service
@Slf4j
public class MyEventConsumer {
    private final KafkaMessageBatchProcessor processor;
    private final MyEventService eventService;
    
    public MyEventConsumer(ErrorEventPublisher errorPublisher) {
        this.processor = new KafkaMessageBatchProcessor(
            4,  // parallelism level
            3,  // max retries
            "my-service",
            errorPublisher
        );
    }
    
    @KafkaListener(topics = "my-events-topic", groupId = "my-service-group")
    public void consume(Message<MyEvent> message, Acknowledgment ack) {
        processor.processKafka(
            message,
            this::handleEvent,
            "my-events-topic",
            ack,
            0  // retry count
        );
    }
    
    @Idempotent("Check correlationId before processing")
    private void handleEvent(Message<MyEvent> message) {
        MyEvent event = (MyEvent) message.getPayload();
        
        // Check if already processed (idempotency key)
        String idempotencyKey = event.getCorrelationId() + "-" + extractEventId(message);
        if (eventService.alreadyProcessed(idempotencyKey)) {
            log.info("Event already processed: {}", idempotencyKey);
            return;
        }
        
        // Process event
        eventService.process(event);
        eventService.recordProcessed(idempotencyKey);
    }
}
```

### Batch Processing

```java
@KafkaListener(topics = "my-events-topic", groupId = "my-service-group")
public void consumeBatch(List<Message<MyEvent>> messages, Acknowledgment ack) {
    processor.processBatch(
        messages,
        this::handleEvent,
        msg -> extractKey(msg),  // Key extractor for grouping
        ack,
        "my-events-topic"
    );
}
```

### Testing

```java
@ExtendWith(SpringExtension.class)
public class MyEventConsumerTest extends EmbeddedKafkaTestBase {
    
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;
    
    @Autowired
    private Consumer<String, MyEvent> consumer;
    
    @Test
    public void testEventProcessing() {
        // Arrange
        EventMetadata metadata = AvroTestFactory.createTestEventMetadata("MyEventType", "test-service");
        MyEvent event = new MyEvent(metadata, "test payload");
        
        // Act
        kafkaTemplate.send("my-events-topic", metadata.getEventId(), event);
        
        // Assert
        KafkaAssertions.assertMessagePublished(consumer, "my-events-topic", metadata.getEventId(), 5000);
    }
}
```

## Error Handling Flow

```
Message Consumed
    ↓
Process via processKafka()
    ├─ Success → Commit → Complete
    │
    └─ Exception
        ├─ CONSUMER_KAFKA (deserialization, validation)
        │  ├─ Retry < maxRetries → Exponential backoff → Retry
        │  └─ Retry exhausted → Publish ErrorEvent → Commit
        │
        ├─ PROCESSOR (NullPointerException, business logic error)
        │  ├─ If @Idempotent:
        │  │  ├─ Retry < maxRetries → Exponential backoff → Retry
        │  │  └─ Retry exhausted → Publish ErrorEvent → Commit
        │  │
        │  └─ If NOT @Idempotent:
        │     └─ Publish ErrorEvent → Commit (safe: no retries to prevent duplicates)
        │
        └─ PRODUCER_KAFKA (error event publishing fails)
           └─ Log CRITICAL warning → Commit (message already processed locally)
              [TODO: Implement persistent error storage for async retry]
```

## Advanced: Producer Error Handling

### The Problem

```
Message successfully processed BUT error publishing fails:
1. processor.accept(message) → SUCCESS (Order created in DB)
2. errorEventPublisher.publishToErrorTopic(...) → TIMEOUT (Kafka unreachable)
3. handleProcessingError() called with publishException
4. Current behavior: Log & commit (prevents reprocessing)
5. Result: Error event is lost!
```

### Current Solution (v1.0.0)

For **v1.0.0 (Current)**, the framework:
- Logs a **CRITICAL warning** if error event publishing fails
- Commits the offset anyway (safe: message already processed)
- This prevents duplicate processing but may lose error context

### Future Solution (v1.1.0+)

Planned improvements:
1. **Local Error Event Persistence**
   - Store failed error events in local database/cache
   - Async background thread retries publishing
   - Ensures no error event is lost

2. **Saga/Compensation Pattern**
   - Track "message processed but error not published" state
   - Periodic reconciliation job verifies all errors are published
   - Manual intervention for persistent failures

3. **Two-Phase Commit**
   - Publish error event before committing offset
   - Only commit if error event published successfully
   - Trade-off: More complex, may reprocess if commit fails

## DLQ and Error Topics

- **DLQ Topic**: `{topic-name}.dlq` - For infrastructure-level monitoring
- **Error Event Topic**: `{topic-name}.error-events` - Standardized error events with full context
- Dead-letter processors can replay events using `EventReplayEngine`

## Schema Evolution

EventMetadata supports versioning via `SchemaVersion` (major, minor). 

Applications should:
1. Store custom event schema version in their event class
2. Implement compatibility checks during consumption
3. Use version info for conditional deserialization/processing

## Multi-Tenancy

`EventMetadata` includes optional `tenantId` field. Applications should:
1. Populate tenantId during event creation
2. Use it for filtering/processing decisions
3. Include in correlation logs via MDC

## Performance Tuning

### Producer
- Adjust `batch-size` and `linger-ms` based on throughput requirements
- Enable compression for high-volume topics

### Consumer
- Tune `max-poll-records` for batch size
- Adjust `session-timeout-ms` and `heartbeat-interval-ms` for rebalancing behavior
- Set parallelism in `KafkaMessageBatchProcessor` based on available CPU cores

### Observability
- Enable Prometheus scraping for metrics
- Configure OTEL exporter for distributed tracing
- Set appropriate log levels for production

## Dependencies

- Spring Boot 3.2.4+
- Kafka 3.x+
- Avro 1.11.3+
- Protobuf 3.24.4+
- Micrometer 1.12.2+
- OpenTelemetry 1.36.0+
- Logstash Logback Encoder 7.4+

## Building

```bash
mvn clean install
```

## Running Tests

```bash
mvn test
```

## License

Internal library for Kafka-driven microservices.

## Contributing

Follow Spring Boot conventions and include tests for all new features.

