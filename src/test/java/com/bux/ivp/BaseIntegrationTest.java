package com.bux.ivp;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import org.junit.jupiter.api.BeforeEach;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Shared base class for all integration tests.
 *
 * <p>Containers are started once in a static initializer and reused across all subclasses,
 * keeping total test-suite startup time to a single container boot cycle.
 *
 * <p>Each subclass is responsible for cleaning up its own database state in {@code @BeforeEach}
 * via the injected repositories, ensuring test isolation without requiring {@code @DirtiesContext}.
 */
@SpringBootTest
public abstract class BaseIntegrationTest {

    // ─── Shared containers (started once in a static initializer before Spring context) ────────

    static final KafkaContainer kafkaContainer;
    static final PostgreSQLContainer<?> postgresContainer;

    static {
        kafkaContainer = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));
        postgresContainer = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                .withDatabaseName("ivp_test")
                .withUsername("ivp_test")
                .withPassword("ivp_test");

        kafkaContainer.start();
        postgresContainer.start();
        waitUntilJdbcAcceptsConnections(postgresContainer);
    }

    /**
     * Colima/VZ port forwarding can lag behind Testcontainers' internal readiness check.
     * Retry from the host JVM until JDBC connections succeed before Spring Boot starts.
     */
    private static void waitUntilJdbcAcceptsConnections(PostgreSQLContainer<?> container) {
        int maxAttempts = 30;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try (Connection ignored = DriverManager.getConnection(
                    container.getJdbcUrl(), container.getUsername(), container.getPassword())) {
                return;
            } catch (SQLException ex) {
                if (attempt == maxAttempts) {
                    throw new IllegalStateException(
                            "PostgreSQL container not reachable from host after "
                                    + maxAttempts + " attempts: "
                                    + container.getJdbcUrl(),
                            ex);
                }
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting for PostgreSQL", ie);
                }
            }
        }
    }

    // ─── Spring context property overrides ────────────────────────────────────────────────────

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafkaContainer::getBootstrapServers);
        registry.add("spring.datasource.url", postgresContainer::getJdbcUrl);
        registry.add("spring.datasource.username", postgresContainer::getUsername);
        registry.add("spring.datasource.password", postgresContainer::getPassword);
    }

    // ─── Injected beans ───────────────────────────────────────────────────────────────────────

    @Autowired
    protected KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    protected ObjectMapper objectMapper;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @BeforeEach
    void awaitKafkaListenerAssignment() {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
        while (System.currentTimeMillis() < deadline) {
            boolean allAssigned = kafkaListenerEndpointRegistry.getListenerContainers().stream()
                    .allMatch(container -> container.isRunning()
                            && !container.getAssignedPartitions().isEmpty());
            if (allAssigned && !kafkaListenerEndpointRegistry.getListenerContainers().isEmpty()) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for Kafka listeners", ex);
            }
        }
        throw new IllegalStateException("Kafka listeners did not receive partition assignments within 30s");
    }

    // ─── Test helpers ─────────────────────────────────────────────────────────────────────────

    /**
     * Publishes a command or event payload to the given Kafka topic.
     *
     * <p>Sets the {@code __TypeId__} header so that the application's {@link
     * org.springframework.kafka.support.serializer.JsonDeserializer} can resolve the correct
     * target type without requiring a class-hierarchy type mapping.
     *
     * @param topic      destination topic name
     * @param key        message key (typically planId or commandId as string)
     * @param payload    the object to serialize as JSON
     * @param typeHeader fully-qualified class name of the payload type
     */
    protected void sendCommand(String topic, String key, Object payload, String typeHeader)
            throws Exception {
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, key, payload);
        record.headers().add("__TypeId__", typeHeader.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);
    }

    /**
     * Consumes up to {@code expectedCount} records from the given topic using a dedicated,
     * single-use consumer group (UUID-based) so that it always reads from offset 0 and does not
     * interfere with the application's consumer group.
     *
     * <p>Polls until {@code expectedCount} records are collected or {@code timeout} elapses.
     * Returns whatever was collected — callers should assert the count explicitly.
     *
     * @param topic         the topic to consume from
     * @param expectedCount how many records to wait for
     * @param timeout       maximum time to wait
     * @return raw string records (values are JSON); callers deserialize with {@link #objectMapper}
     */
    protected List<ConsumerRecord<String, String>> consumeEvents(
            String topic, int expectedCount, Duration timeout) {

        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        // Unique group per call — always reads from the beginning of the topic.
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(List.of(topic));
            while (collected.size() < expectedCount && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(500));
                polled.forEach(collected::add);
            }
        }

        return collected;
    }

    /**
     * Convenience overload that waits up to 10 seconds (sufficient for local Testcontainers runs).
     */
    protected List<ConsumerRecord<String, String>> consumeEvents(String topic, int expectedCount) {
        return consumeEvents(topic, expectedCount, Duration.ofSeconds(10));
    }

    /**
     * Runs {@code action} (typically a command send), then collects only records published after
     * the action starts. Uses {@link KafkaConsumer#endOffsets} rather than {@code seekToEnd} so
     * messages are not missed when earlier tests have already written to the topic.
     */
    protected List<ConsumerRecord<String, String>> consumeNewEvents(
            String topic, int expectedCount, Duration timeout, Supplier<Void> action) {

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();

        try (KafkaConsumer<String, String> consumer = newTestConsumer("test-new-events")) {
            consumer.subscribe(List.of(topic));
            awaitPartitionAssignment(consumer);

            Map<TopicPartition, Long> endOffsetsBefore = new HashMap<>(consumer.endOffsets(consumer.assignment()));

            action.get();

            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (collected.size() < expectedCount && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
                polled.forEach(record -> {
                    if (isRecordAfterSnapshot(record, endOffsetsBefore)) {
                        collected.add(record);
                    }
                });
            }
        }

        return collected;
    }

    /**
     * Waits up to {@code timeout} for new records published after this call starts.
     * Seeks to the end of all partitions first so earlier test events are ignored.
     */
    protected void assertNoNewEvents(String topic, Duration timeout) {
        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();

        try (KafkaConsumer<String, String> consumer = newTestConsumer("test-no-events")) {
            consumer.subscribe(List.of(topic));
            awaitPartitionAssignment(consumer);

            Map<TopicPartition, Long> endOffsetsBefore = new HashMap<>(consumer.endOffsets(consumer.assignment()));

            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
                polled.forEach(record -> {
                    if (isRecordAfterSnapshot(record, endOffsetsBefore)) {
                        collected.add(record);
                    }
                });
            }
        }

        if (!collected.isEmpty()) {
            throw new AssertionError("Expected no new events on " + topic + " but got: " + collected);
        }
    }

    private KafkaConsumer<String, String> newTestConsumer(String groupPrefix) {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupPrefix + "-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        return new KafkaConsumer<>(consumerProps);
    }

    private static void awaitPartitionAssignment(KafkaConsumer<?, ?> consumer) {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(10).toMillis();
        while (consumer.assignment().isEmpty() && System.currentTimeMillis() < deadline) {
            consumer.poll(Duration.ofMillis(200));
        }
        if (consumer.assignment().isEmpty()) {
            throw new IllegalStateException("Timed out waiting for Kafka consumer partition assignment");
        }
    }

    /**
     * {@code endOffsets} returns the next append offset (log end). Records at or above that
     * offset were written after the snapshot was taken.
     */
    private static boolean isRecordAfterSnapshot(
            ConsumerRecord<String, String> record, Map<TopicPartition, Long> endOffsetsBefore) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        Long endOffsetBefore = endOffsetsBefore.get(partition);
        return endOffsetBefore != null && record.offset() >= endOffsetBefore;
    }

    /**
     * Shorthand for sending a command with the type header derived from the payload's class name.
     */
    protected void sendCommand(String topic, String key, Object payload) throws Exception {
        sendCommand(topic, key, payload, payload.getClass().getName());
    }
}
