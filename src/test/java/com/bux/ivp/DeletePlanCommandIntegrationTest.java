package com.bux.ivp;

import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.dto.DeletePlanCommand;
import com.bux.ivp.config.KafkaTopics;
import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanStatus;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.PlanCreatedEvent;
import com.bux.ivp.event.dto.PlanDeletedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DeletePlanCommandIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private PlanRepository planRepository;

    @BeforeEach
    void cleanDatabase() {
        planRepository.deleteAll();
    }

    @Test
    void deletePlan_happyPath_publishesEventAndSoftDeletesPlan() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID planId = createActivePlan(userId);

        DeletePlanCommand command = new DeletePlanCommand(planId);

        List<ConsumerRecord<String, String>> events = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, command.planId().toString(), command);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });

        assertThat(events).hasSize(1);
        PlanDeletedEvent event = objectMapper.readValue(events.getFirst().value(), PlanDeletedEvent.class);

        assertThat(event.planId()).isEqualTo(planId);
        assertThat(event.userId()).isEqualTo(userId);
        assertThat(event.deletedAt()).isNotNull();

        Plan plan = planRepository.findById(planId).orElseThrow();
        assertThat(plan.getStatus()).isEqualTo(PlanStatus.DELETED);
    }

    @Test
    void deletePlan_alreadyDeleted_isIdempotent() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID planId = createActivePlan(userId);
        DeletePlanCommand command = new DeletePlanCommand(planId);

        List<ConsumerRecord<String, String>> firstEvent = consumeNewEvents(
                KafkaTopics.IVP_EVENTS,
                1,
                Duration.ofSeconds(10),
                () -> {
                    try {
                        sendCommand(KafkaTopics.IVP_COMMANDS, command.planId().toString(), command);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                    return null;
                });
        assertThat(firstEvent).hasSize(1);

        DeletePlanCommand duplicateDelete = new DeletePlanCommand(planId);
        sendCommand(KafkaTopics.IVP_COMMANDS, duplicateDelete.planId().toString(), duplicateDelete);

        assertNoNewEvents(KafkaTopics.IVP_EVENTS, Duration.ofSeconds(5));

        Plan plan = planRepository.findById(planId).orElseThrow();
        assertThat(plan.getStatus()).isEqualTo(PlanStatus.DELETED);
    }

    @Test
    void deletePlan_unknownPlanId_isHandledGracefully() throws Exception {
        UUID unknownPlanId = UUID.randomUUID();
        DeletePlanCommand command = new DeletePlanCommand(unknownPlanId);

        sendCommand(KafkaTopics.IVP_COMMANDS, command.planId().toString(), command);

        assertNoNewEvents(KafkaTopics.IVP_EVENTS, Duration.ofSeconds(5));
        assertThat(planRepository.count()).isZero();
    }

    private UUID createActivePlan(UUID userId) throws Exception {
        UUID createCommandId = UUID.randomUUID();
        CreatePlanCommand createCommand = new CreatePlanCommand(
                createCommandId,
                userId,
                "Monthly Tech",
                15,
                List.of(new CreatePlanCommand.Investment("AAPL", new BigDecimal("100.00")))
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
        return createdEvent.planId();
    }
}
