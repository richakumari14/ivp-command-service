package com.bux.ivp;

import com.bux.ivp.command.dto.CreateOrderCommand;
import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.dto.DeletePlanCommand;
import com.bux.ivp.command.dto.ExecutePlanCommand;
import com.bux.ivp.config.KafkaTopics;
import com.bux.ivp.domain.model.ExecutionStatus;
import com.bux.ivp.event.dto.ExecutionResult;
import com.bux.ivp.domain.model.PlanExecution;
import com.bux.ivp.domain.repository.PlanExecutionRepository;
import com.bux.ivp.domain.repository.PlanOrderRepository;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.OrderExecutedEvent;
import com.bux.ivp.event.dto.OrderFailedEvent;
import com.bux.ivp.event.dto.PlanCreatedEvent;
import com.bux.ivp.event.dto.PlanExecutionCompletedEvent;
import com.bux.ivp.event.dto.PlanOrderFilledEvent;
import com.bux.ivp.event.dto.PlanOrderRejectedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration tests covering the full IVP lifecycle across Kafka topics.
 */
class IvpCommandServiceIntegrationTest extends BaseIntegrationTest {

    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 3, 1);

    @Autowired
    private PlanRepository planRepository;

    @Autowired
    private PlanExecutionRepository planExecutionRepository;

    @Autowired
    private PlanOrderRepository planOrderRepository;

    @BeforeEach
    void cleanDatabase() {
        planOrderRepository.deleteAll();
        planExecutionRepository.deleteAll();
        planRepository.deleteAll();
    }

    @Test
    void fullLifecycle_assignmentExample_completesPartiallyFilled() throws Exception {
        UUID userId = UUID.randomUUID();

        // 1. Create plan — Monthly Tech with AAPL=100, GOOGL=50
        CreatePlanCommand createCommand = new CreatePlanCommand(
                UUID.randomUUID(),
                userId,
                "Monthly Tech",
                15,
                List.of(
                        new CreatePlanCommand.Investment("AAPL", new BigDecimal("100.00")),
                        new CreatePlanCommand.Investment("GOOGL", new BigDecimal("50.00"))
                )
        );

        List<ConsumerRecord<String, String>> createdEvents = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, createCommand.commandId().toString(), createCommand);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        PlanCreatedEvent planCreated = objectMapper.readValue(createdEvents.getFirst().value(), PlanCreatedEvent.class);
        UUID planId = planCreated.planId();
        assertThat(planCreated.userId()).isEqualTo(userId);
        assertThat(planCreated.name()).isEqualTo("Monthly Tech");

        // 2. Execute plan for 2026-03-01
        ExecutePlanCommand executeCommand = new ExecutePlanCommand(planId, EXECUTION_DATE);

        List<ConsumerRecord<String, String>> orderCommandRecords = consumeNewEvents(
                KafkaTopics.ORDER_COMMANDS,
                2,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, executeCommand.planId().toString(), executeCommand);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        List<CreateOrderCommand> orderCommands = orderCommandRecords.stream()
                .map(record -> {
                    try {
                        return objectMapper.readValue(record.value(), CreateOrderCommand.class);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                })
                .toList();

        assertThat(orderCommands).hasSize(2);
        assertThat(orderCommands).extracting(CreateOrderCommand::userId).containsOnly(userId);
        assertThat(orderCommands).extracting(CreateOrderCommand::orderDirection).containsOnly("BUY");
        assertThat(orderCommands).extracting(CreateOrderCommand::instrument).containsExactlyInAnyOrder("AAPL", "GOOGL");

        Map<String, CreateOrderCommand> ordersByInstrument = orderCommands.stream()
                .collect(Collectors.toMap(CreateOrderCommand::instrument, Function.identity()));

        UUID aaplOrderId = ordersByInstrument.get("AAPL").orderId();
        UUID googlOrderId = ordersByInstrument.get("GOOGL").orderId();

        // 3. AAPL order filled
        List<ConsumerRecord<String, String>> afterAaplFilled = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(
                                KafkaTopics.ORDER_EVENTS,
                                aaplOrderId.toString(),
                                new OrderExecutedEvent(aaplOrderId, Instant.now()));
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        PlanOrderFilledEvent aaplFilled = objectMapper.readValue(
                afterAaplFilled.getFirst().value(), PlanOrderFilledEvent.class);
        assertThat(aaplFilled.orderId()).isEqualTo(aaplOrderId);
        assertThat(aaplFilled.planId()).isEqualTo(planId);
        assertThat(aaplFilled.instrument()).isEqualTo("AAPL");
        assertThat(aaplFilled.amount()).isEqualByComparingTo(new BigDecimal("100.00"));

        // 4. GOOGL order rejected — triggers partial completion
        List<ConsumerRecord<String, String>> afterGooglRejected = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                2,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(
                                KafkaTopics.ORDER_EVENTS,
                                googlOrderId.toString(),
                                new OrderFailedEvent(googlOrderId, "insufficient liquidity", Instant.now()));
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        assertThat(countEventsByType(afterGooglRejected, "PlanOrderRejectedEvent")).isEqualTo(1);
        assertThat(countEventsByType(afterGooglRejected, "PlanExecutionCompletedEvent")).isEqualTo(1);

        PlanOrderRejectedEvent googlRejected = findEvent(afterGooglRejected, PlanOrderRejectedEvent.class);
        assertThat(googlRejected.orderId()).isEqualTo(googlOrderId);
        assertThat(googlRejected.planId()).isEqualTo(planId);
        assertThat(googlRejected.instrument()).isEqualTo("GOOGL");
        assertThat(googlRejected.amount()).isEqualByComparingTo(new BigDecimal("50.00"));
        assertThat(googlRejected.failureReason()).isEqualTo("insufficient liquidity");

        PlanExecutionCompletedEvent completed = findEvent(afterGooglRejected, PlanExecutionCompletedEvent.class);
        assertThat(completed.planId()).isEqualTo(planId);
        assertThat(completed.executionDate()).isEqualTo(EXECUTION_DATE);
        assertThat(completed.result()).isEqualTo(ExecutionResult.PARTIALLY_FILLED);

        PlanExecution execution = planExecutionRepository
                .findByPlanIdAndExecutionDate(planId, EXECUTION_DATE)
                .orElseThrow();
        assertThat(execution.getStatus()).isEqualTo(ExecutionStatus.PARTIALLY_FILLED);
    }

    @Test
    void executeDeletedPlan_doesNotCreateOrders() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID planId = createPlan(userId);

        DeletePlanCommand deleteCommand = new DeletePlanCommand(planId);
        consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, deleteCommand.planId().toString(), deleteCommand);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        ExecutePlanCommand executeCommand = new ExecutePlanCommand(planId, EXECUTION_DATE);
        sendCommand(KafkaTopics.IVP_COMMANDS, executeCommand.planId().toString(), executeCommand);

        assertNoNewEvents(KafkaTopics.ORDER_COMMANDS, Duration.ofSeconds(5));
        assertThat(planExecutionRepository.count()).isZero();
        assertThat(planOrderRepository.count()).isZero();
    }

    @Test
    void orderExecuted_unknownOrderId_isHandledGracefully() throws Exception {
        UUID unknownOrderId = UUID.randomUUID();
        OrderExecutedEvent event = new OrderExecutedEvent(unknownOrderId, Instant.now());

        sendCommand(KafkaTopics.ORDER_EVENTS, unknownOrderId.toString(), event);

        assertNoNewEvents(KafkaTopics.IVP_EVENTS, Duration.ofSeconds(5));
        assertThat(planOrderRepository.count()).isZero();
    }

    private UUID createPlan(UUID userId) throws Exception {
        CreatePlanCommand createCommand = new CreatePlanCommand(
                UUID.randomUUID(),
                userId,
                "Monthly Tech",
                15,
                List.of(
                        new CreatePlanCommand.Investment("AAPL", new BigDecimal("100.00")),
                        new CreatePlanCommand.Investment("GOOGL", new BigDecimal("50.00"))
                )
        );

        List<ConsumerRecord<String, String>> events = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, createCommand.commandId().toString(), createCommand);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        PlanCreatedEvent createdEvent = objectMapper.readValue(events.getFirst().value(), PlanCreatedEvent.class);
        return createdEvent.planId();
    }

    private long countEventsByType(List<ConsumerRecord<String, String>> records, String typeSuffix) {
        return records.stream()
                .filter(record -> eventType(record).endsWith(typeSuffix))
                .count();
    }

    private String eventType(ConsumerRecord<String, String> record) {
        byte[] typeHeader = record.headers().lastHeader("__TypeId__").value();
        String fullType = new String(typeHeader);
        int lastDot = fullType.lastIndexOf('.');
        return lastDot >= 0 ? fullType.substring(lastDot + 1) : fullType;
    }

    private <T> T findEvent(List<ConsumerRecord<String, String>> records, Class<T> type) {
        return records.stream()
                .filter(record -> eventType(record).equals(type.getSimpleName()))
                .map(record -> {
                    try {
                        return objectMapper.readValue(record.value(), type);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                })
                .findFirst()
                .orElseThrow();
    }
}
