package com.bux.ivp;

import com.bux.ivp.command.dto.CreateOrderCommand;
import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.dto.ExecutePlanCommand;
import com.bux.ivp.config.KafkaTopics;
import com.bux.ivp.domain.model.ExecutionStatus;
import com.bux.ivp.domain.model.OrderStatus;
import com.bux.ivp.domain.model.PlanExecution;
import com.bux.ivp.domain.model.PlanOrder;
import com.bux.ivp.domain.repository.PlanExecutionRepository;
import com.bux.ivp.domain.repository.PlanOrderRepository;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.PlanCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ExecutePlanCommandIntegrationTest extends BaseIntegrationTest {

    private record PlanInfo(UUID planId, UUID userId) {}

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
    void executePlan_happyPath_publishesCreateOrderCommandsForEachInvestment() throws Exception {
        PlanInfo planInfo = createActivePlanWithTwoInvestments();
        UUID planId = planInfo.planId();
        UUID userId = planInfo.userId();

        ExecutePlanCommand command = new ExecutePlanCommand(planId, EXECUTION_DATE);

        List<ConsumerRecord<String, String>> orderCommands = consumeNewEvents(
                KafkaTopics.ORDER_COMMANDS,
                2,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, command.planId().toString(), command);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        assertThat(orderCommands).hasSize(2);

        List<CreateOrderCommand> commands = orderCommands.stream()
                .map(record -> {
                    try {
                        return objectMapper.readValue(record.value(), CreateOrderCommand.class);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                })
                .toList();

        assertThat(commands).extracting(CreateOrderCommand::userId).containsOnly(userId);
        assertThat(commands).extracting(CreateOrderCommand::orderDirection).containsOnly("BUY");
        assertThat(commands).extracting(CreateOrderCommand::instrument).containsExactlyInAnyOrder("AAPL", "GOOGL");
        assertThat(commands).extracting(CreateOrderCommand::orderId).doesNotContainNull();

        assertThat(commands.stream()
                .filter(cmd -> "AAPL".equals(cmd.instrument()))
                .findFirst().orElseThrow().amount())
                .isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(commands.stream()
                .filter(cmd -> "GOOGL".equals(cmd.instrument()))
                .findFirst().orElseThrow().amount())
                .isEqualByComparingTo(new BigDecimal("50.00"));

        PlanExecution execution = planExecutionRepository.findByPlanIdAndExecutionDate(planId, EXECUTION_DATE)
                .orElseThrow();
        assertThat(execution.getStatus()).isEqualTo(ExecutionStatus.PENDING);

        List<PlanOrder> orders = planOrderRepository.findByExecutionId(execution.getExecutionId());
        assertThat(orders).hasSize(2);
        assertThat(orders).extracting(PlanOrder::getStatus).containsOnly(OrderStatus.PENDING);
        assertThat(orders).extracting(PlanOrder::getInstrument).containsExactlyInAnyOrder("AAPL", "GOOGL");
    }

    @Test
    void executePlan_samePlanAndDate_isIdempotent() throws Exception {
        UUID planId = createActivePlanWithTwoInvestments().planId();
        ExecutePlanCommand firstCommand = new ExecutePlanCommand(planId, EXECUTION_DATE);

        List<ConsumerRecord<String, String>> firstOrders = consumeNewEvents(
                KafkaTopics.ORDER_COMMANDS,
                2,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, firstCommand.planId().toString(), firstCommand);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });
        assertThat(firstOrders).hasSize(2);

        ExecutePlanCommand duplicateCommand = new ExecutePlanCommand(planId, EXECUTION_DATE);
        sendCommand(KafkaTopics.IVP_COMMANDS, duplicateCommand.planId().toString(), duplicateCommand);

        assertNoNewEvents(KafkaTopics.ORDER_COMMANDS, Duration.ofSeconds(5));

        assertThat(planExecutionRepository.findByPlanIdAndExecutionDate(planId, EXECUTION_DATE)).isPresent();
        assertThat(planOrderRepository.findAll()).hasSize(2);
    }

    private PlanInfo createActivePlanWithTwoInvestments() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID createCommandId = UUID.randomUUID();
        CreatePlanCommand createCommand = new CreatePlanCommand(
                createCommandId,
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
                        sendCommand(KafkaTopics.IVP_COMMANDS, createCommandId.toString(), createCommand);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        PlanCreatedEvent createdEvent = objectMapper.readValue(events.getFirst().value(), PlanCreatedEvent.class);
        return new PlanInfo(createdEvent.planId(), createdEvent.userId());
    }
}
