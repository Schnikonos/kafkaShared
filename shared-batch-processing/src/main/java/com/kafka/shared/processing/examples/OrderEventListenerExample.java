package com.kafka.shared.processing.examples;

import com.kafka.shared.error.publisher.ErrorEventPublisher;
import com.kafka.shared.processing.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Repository;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
/**
 * Complete example showing how to use KafkaMessageBatchProcessor + KafkaMessageConsumer
 * with graceful shutdown, maintenance mode, and duplicate prevention.
 *
 * This example assumes a simple Order event:
 * <pre>{@code
 * public class Order {
 *     private String orderId;
 *     private String userId;
 *     private double amount;
 *     private String status;
 *     // getters/setters
 * }
 * }</pre>
 */

// ============================================================
// 1. CONFIGURATION - Set up processors and consumers
// ============================================================

@Configuration
@EnableKafka
@ConditionalOnProperty(name = "app.kafka.consumer.enabled", havingValue = "true", matchIfMissing = true)
class ExampleKafkaConsumerConfiguration {

    private KafkaMessageConsumer kafkaMessageConsumer;

    /**
     * Create the batch processor
     * - 4 parallel threads
     * - Retry up to 3 times with exponential backoff
     * - Service name: "order-service"
     */
    @Bean
    public KafkaMessageBatchProcessor kafkaMessageBatchProcessor(
            ErrorEventPublisher errorEventPublisher) {
        return new KafkaMessageBatchProcessor(
            4,                    // parallelism level
            "order-service",      // service name
            errorEventPublisher
        );
    }

    /**
     * Create the consumer helper
     * - Handles graceful shutdown
     * - Supports maintenance mode
     * - Tracks offsets for duplicate prevention
     */
    @Bean
    public KafkaMessageConsumer kafkaMessageConsumer(
            KafkaMessageBatchProcessor processor) {
        this.kafkaMessageConsumer = new KafkaMessageConsumer(
            "order-events",           // topic
            "order-consumer-group",   // groupId
            processor,
            Duration.ofSeconds(30)    // wait 30s for current messages on shutdown
        );
        return this.kafkaMessageConsumer;
    }

    /**
     * Start consuming on application startup
     */
    @PostConstruct
    public void startConsumer() {
        if (kafkaMessageConsumer != null) {
            kafkaMessageConsumer.start();
        }
    }

    /**
     * Graceful shutdown on application termination
     */
    @PreDestroy
    public void stopConsumer() {
        if (kafkaMessageConsumer != null) {
            kafkaMessageConsumer.stop(Duration.ofSeconds(30));
        }
    }
}


// ============================================================
// 2. LISTENER - Consume messages from Kafka topic
// ============================================================

@Component
@Slf4j
class OrderEventListener {

    @Autowired
    private KafkaMessageBatchProcessor processor;

    @Autowired
    private KafkaMessageConsumer consumer;

    @Autowired
    private OrderService orderService;

    /**
     * Single message listener (RECOMMENDED for safety)
     * - No parallelism, but guarantees no duplicates (except during retries)
     * - Safest option for most applications
     *
     * Process flow:
     * 1. Message arrives from Kafka
     * 2. processKafka() wraps execution with logging, retry, and commit logic
     * 3. handleOrder() executed (idempotent)
     * 4. On error: Classify, retry if safe, or publish to error-event topic
     * 5. Acknowledge/commit offset
     */
    @KafkaListener(
        topics = "order-events",
        groupId = "order-consumer-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeSingleMessage(Message<Order> message, Acknowledgment acknowledgment) {
        log.debug("Received message: {}", message.getHeaders().getId());

        // Skip if in maintenance mode or shutdown
        if (!consumer.shouldAcceptMessages()) {
            log.info("Message skipped: maintenance_mode={}, stopping={}",
                consumer.isInMaintenanceMode(), consumer.shouldStop.get());
            return;
        }

        // Process with framework error handling
        processor.processKafka(
            message,
            this::handleOrder,       // Processor function
            "order-events",          // Topic name
            acknowledgment           // Manual commit
        );
    }

    /**
     * Batch message listener (FOR HIGH THROUGHPUT with duplicate prevention)
     * - Parallel processing by key (user ID preserves ordering within user)
     * - OffsetTracker prevents duplicate processing in parallel failures
     * - REQUIRES @Idempotent processors
     */
    @KafkaListener(
        topics = "order-events",
        groupId = "order-batch-group",
        containerFactory = "kafkaListenerContainerFactory",
        concurrency = "4"
    )
    public void consumeBatch(List<Message<Order>> messages, Acknowledgment acknowledgment) {
        log.info("Received batch: {} messages", messages.size());

        // Skip if in maintenance mode or shutdown
        if (!consumer.shouldAcceptMessages()) {
            log.info("Batch skipped: maintenance_mode={}, stopping={}",
                consumer.isInMaintenanceMode(), consumer.shouldStop.get());
            return;
        }

        // Extract partition from first message for offset tracking
        Integer partition = (Integer) messages.get(0)
            .getHeaders().get("kafka_receivedPartitionId");

        log.debug("Processing batch for partition: {}", partition);

        // Process batch with parallel execution, grouped by user ID
        processor.processBatch(
            messages,
            this::handleOrder,              // Processor function (must be @Idempotent)
            msg -> extractUserId(msg),      // Group by user ID for ordering
            acknowledgment,
            "order-events"
        );
    }

    /**
     * Handle an order event - MUST be idempotent for batch processing
     *
     * This function will be retried on transient failures if marked @Idempotent.
     * Database unique constraints ensure duplicate orders are rejected.
     */
    @Idempotent("Database unique constraint on orderId + version checking")
    private void handleOrder(Message<Order> message) {
        Order order = (Order) message.getPayload();

        log.info("Processing order: id={}, userId={}, amount={}",
            order.getOrderId(),
            order.getUserId(),
            order.getAmount());

        try {
            // This is idempotent because:
            // 1. Database has UNIQUE(order_id)
            // 2. Second INSERT fails but is safely caught
            // 3. End result: order exists in DB (idempotent)
            orderService.createOrder(order);

            log.info("Order created successfully: id={}", order.getOrderId());

        } catch (Exception e) {
            // Database unique constraint violation (order already exists)
            if (e.getMessage().contains("duplicate") || e.getMessage().contains("unique")) {
                log.info("Order already processed (idempotent): id={}", order.getOrderId());
                // Returning normally (idempotent) - framework will not retry
            } else {
                // Genuine error - re-throw for framework to handle
                throw new RuntimeException("Failed to create order: " + order.getOrderId(), e);
            }
        }
    }

    /**
     * Extract user ID for grouping in batch processing
     * Messages with same user ID are processed sequentially (preserves order)
     * Different user IDs are processed in parallel
     */
    private String extractUserId(Message<Order> message) {
        Order order = (Order) message.getPayload();
        return order.getUserId();
    }

    /**
     * Extract partition for offset tracking
     */
    private int extractPartition(Message<Order> message) {
        return (Integer) message.getHeaders().get("kafka_receivedPartitionId");
    }
}


// ============================================================
// 3. MAINTENANCE HELPER - Graceful shutdown and maintenance mode
// ============================================================

@Component
@Slf4j
class KafkaMaintenanceHelper {

    @Autowired
    private KafkaMessageConsumer kafkaMessageConsumer;

    /**
     * Get current status of consumer
     */
    public Map<String, Object> getConsumerStatus() {
        return Map.of(
            "is_running", kafkaMessageConsumer.isRunning(),
            "is_stopping", kafkaMessageConsumer.shouldStop.get(),
            "maintenance_mode", kafkaMessageConsumer.isInMaintenanceMode(),
            "should_accept_messages", kafkaMessageConsumer.shouldAcceptMessages()
        );
    }

    /**
     * Enable maintenance mode: stop accepting new messages
     */
    public void enableMaintenanceMode() {
        log.info("Enabling maintenance mode...");
        kafkaMessageConsumer.enableMaintenanceMode();
    }

    /**
     * Disable maintenance mode: resume normal processing
     */
    public void disableMaintenanceMode() {
        log.info("Disabling maintenance mode...");
        kafkaMessageConsumer.disableMaintenanceMode();
    }

    /**
     * Graceful shutdown: stop consuming and wait for current batch to complete
     */
    public void gracefulShutdown(int waitSeconds) {
        log.info("Initiating graceful shutdown with {} second wait...", waitSeconds);
        kafkaMessageConsumer.stop(Duration.ofSeconds(waitSeconds));
    }
}


// ============================================================
// 3B. PLACEHOLDER CLASSES (implement in your application)
// ============================================================

/**
 * Placeholder Order class - implement your own version
 */
class Order {
    private String orderId;
    private String userId;
    private double amount;
    private String status;

    public String getOrderId() { return orderId; }
    public String getUserId() { return userId; }
    public double getAmount() { return amount; }
    public String getStatus() { return status; }
}

/**
 * Placeholder OrderRepository - implement your own version
 */
@Repository
interface OrderRepository {
    void save(Order order);
    Optional<Order> findById(String id);
}


// ============================================================
// 4. SERVICE - Business logic with idempotency
// ============================================================

@Service
@Slf4j
class OrderService {

    @Autowired
    private OrderRepository orderRepository;

    /**
     * Create an order - idempotent due to unique constraint
     *
     * Database schema must have:
     * CREATE UNIQUE INDEX idx_order_id ON orders(id);
     */
    public void createOrder(Order order) {
        try {
            orderRepository.save(order);
            log.info("Order saved: {}", order.getOrderId());

        } catch (Exception e) {
            if (e.getMessage().contains("duplicate") || e.getMessage().contains("unique")) {
                // Order already exists - this is idempotent (no action needed)
                log.info("Order already exists: {}", order.getOrderId());
            } else {
                throw e;
            }
        }
    }

    /**
     * Check if order already processed (for batch idempotency)
     */
    public boolean alreadyProcessed(String orderId) {
        return orderRepository.findById(orderId).isPresent();
    }
}


// ============================================================
// 5. CONFIGURATION PROPERTIES
// ============================================================

/**
 * Add to application.yml:
 *
 * kafka:
 *   shared:
 *     bootstrap-servers: localhost:9092
 *     consumer:
 *       group-id: order-consumer-group
 *       auto-commit: false  # CRITICAL: Always false for manual control
 *       max-poll-records: 100
 *       session-timeout-ms: 30000
 *     topics:
 *       partitions: 3
 *       replication-factor: 3
 *
 * app:
 *   kafka:
 *     consumer:
 *       enabled: true
 */


// ============================================================
// 6. TESTING
// ============================================================

/**
 * Test example:
 *
 * @SpringBootTest
 * @EmbeddedKafka(partitions = 1)
 * public class OrderEventListenerTest extends EmbeddedKafkaTestBase {
 *
 *     @Autowired
 *     private KafkaTemplate<String, Order> kafkaTemplate;
 *
 *     @Autowired
 *     private OrderRepository orderRepository;
 *
 *     @Autowired
 *     private KafkaMessageConsumer consumer;
 *
 *     @Test
 *     public void testSingleMessageProcessing() throws Exception {
 *         // Arrange
 *         Order order = new Order("order-1", "user-1", 100.0);
 *
 *         // Act
 *         kafkaTemplate.send("order-events", order.getOrderId(), order).get();
 *         Thread.sleep(1000);  // Wait for processing
 *
 *         // Assert
 *         assertTrue(orderRepository.findById("order-1").isPresent());
 *     }
 *
 *     @Test
 *     public void testGracefulShutdown() throws Exception {
 *         // Consumer is running
 *         assertTrue(consumer.isRunning());
 *
 *         // Trigger graceful shutdown
 *         consumer.stop(Duration.ofSeconds(5));
 *
 *         // Consumer stopped
 *         assertFalse(consumer.isRunning());
 *     }
 *
 *     @Test
 *     public void testMaintenanceMode() throws Exception {
 *         // Enable maintenance mode
 *         consumer.enableMaintenanceMode();
 *         assertTrue(consumer.isInMaintenanceMode());
 *
 *         // Messages won't be accepted
 *         assertFalse(consumer.shouldAcceptMessages());
 *
 *         // Disable maintenance mode
 *         consumer.disableMaintenanceMode();
 *         assertTrue(consumer.shouldAcceptMessages());
 *     }
 * }
 */











