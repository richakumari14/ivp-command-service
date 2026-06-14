package com.bux.ivp.domain.service;

import com.bux.ivp.command.dto.DeletePlanCommand;
import com.bux.ivp.command.validation.CommandValidator;
import com.bux.ivp.command.validation.ValidationResult;
import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanStatus;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.PlanDeletedEvent;
import com.bux.ivp.event.publisher.IvpEventPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DeletePlanUseCaseTest {

    @Mock
    private PlanRepository planRepository;
    @Mock
    private CommandValidator commandValidator;
    @Mock
    private IvpEventPublisher eventPublisher;

    private DeletePlanUseCase useCase;

    @BeforeEach
    void setUp() {
        useCase = new DeletePlanUseCase(planRepository, commandValidator, eventPublisher);
    }

    @Test
    void execute_invalidCommand_doesNotSaveOrPublish() {
        DeletePlanCommand command = new DeletePlanCommand(UUID.randomUUID());
        when(commandValidator.validateDeletePlan(command)).thenReturn(ValidationResult.invalid("planId must not be null"));

        useCase.execute(command);

        verify(planRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanDeleted(any());
    }

    @Test
    void execute_planNotFound_doesNotSaveOrPublish() {
        DeletePlanCommand command = new DeletePlanCommand(UUID.randomUUID());
        when(commandValidator.validateDeletePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(command.planId())).thenReturn(Optional.empty());

        useCase.execute(command);

        verify(planRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanDeleted(any());
    }

    @Test
    void execute_planAlreadyDeleted_doesNotSaveOrPublishAgain() {
        DeletePlanCommand command = new DeletePlanCommand(UUID.randomUUID());
        Plan plan = activePlan(command.planId());
        plan.setStatus(PlanStatus.DELETED);

        when(commandValidator.validateDeletePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(command.planId())).thenReturn(Optional.of(plan));

        useCase.execute(command);

        verify(planRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanDeleted(any());
    }

    @Test
    void execute_activePlan_softDeletesAndPublishesEvent() {
        UUID planId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        DeletePlanCommand command = new DeletePlanCommand(planId);
        Plan plan = activePlan(planId, userId);

        when(commandValidator.validateDeletePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(planId)).thenReturn(Optional.of(plan));
        when(planRepository.save(plan)).thenReturn(plan);

        useCase.execute(command);

        assertThat(plan.getStatus()).isEqualTo(PlanStatus.DELETED);
        verify(planRepository).save(plan);

        ArgumentCaptor<PlanDeletedEvent> captor = ArgumentCaptor.forClass(PlanDeletedEvent.class);
        verify(eventPublisher).publishPlanDeleted(captor.capture());
        PlanDeletedEvent event = captor.getValue();
        assertThat(event.planId()).isEqualTo(planId);
        assertThat(event.userId()).isEqualTo(userId);
        assertThat(event.deletedAt()).isNotNull();
    }

    private Plan activePlan(UUID planId) {
        return activePlan(planId, UUID.randomUUID());
    }

    private Plan activePlan(UUID planId, UUID userId) {
        return Plan.builder()
                .planId(planId)
                .userId(userId)
                .name("Test Plan")
                .executionDay(15)
                .status(PlanStatus.ACTIVE)
                .commandId(UUID.randomUUID())
                .build();
    }
}
