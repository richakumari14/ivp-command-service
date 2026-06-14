package com.bux.ivp;

import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.config.KafkaTopics;
import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanStatus;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.PlanCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class CreatePlanCommandIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private PlanRepository planRepository;

    @BeforeEach
    void cleanDatabase() {
        planRepository.deleteAll();
    }

    @Test
    void createPlan_happyPath_publishesEventAndPersistsActivePlan() throws Exception {
        UUID commandId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        CreatePlanCommand command = validCommand(commandId, userId, "Monthly Tech", 15, List.of(
                new CreatePlanCommand.Investment("AAPL", new BigDecimal("100.00")),
                new CreatePlanCommand.Investment("GOOGL", new BigDecimal("50.00"))
        ));

        List<ConsumerRecord<String, String>> events = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, commandId.toString(), command);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });
        assertThat(events).hasSize(1);
        PlanCreatedEvent event = objectMapper.readValue(events.getFirst().value(), PlanCreatedEvent.class);

        assertThat(event.userId()).isEqualTo(userId);
        assertThat(event.name()).isEqualTo("Monthly Tech");
        assertThat(event.executionDay()).isEqualTo(15);
        assertThat(event.planId()).isNotNull();
        assertThat(event.investments()).hasSize(2);
        assertThat(event.createdAt()).isNotNull();

        Plan plan = planRepository.findById(event.planId()).orElseThrow();
        assertThat(plan.getUserId()).isEqualTo(userId);
        assertThat(plan.getName()).isEqualTo("Monthly Tech");
        assertThat(plan.getStatus()).isEqualTo(PlanStatus.ACTIVE);
        assertThat(plan.getCommandId()).isEqualTo(commandId);
        assertThat(plan.getInvestments()).hasSize(2);
    }

    @Test
    void createPlan_duplicateCommandId_isIdempotent() throws Exception {
        UUID commandId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        CreatePlanCommand command = validCommand(commandId, userId, "Monthly Tech", 15, List.of(
                new CreatePlanCommand.Investment("AAPL", new BigDecimal("100.00"))
        ));

        List<ConsumerRecord<String, String>> firstEvent = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, commandId.toString(), command);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });
        assertThat(firstEvent).hasSize(1);

        sendCommand(KafkaTopics.IVP_COMMANDS, commandId.toString(), command);
        assertNoNewEvents(KafkaTopics.IVP_EVENTS, Duration.ofSeconds(5));

        assertThat(planRepository.count()).isOne();
        assertThat(planRepository.findByCommandId(commandId)).isPresent();
    }

    private CreatePlanCommand validCommand(
            UUID commandId,
            UUID userId,
            String name,
            int executionDay,
            List<CreatePlanCommand.Investment> investments) {
        return new CreatePlanCommand(commandId, userId, name, executionDay, investments);
    }
}
