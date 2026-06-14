package com.bux.ivp.domain.service;

import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.validation.CommandValidator;
import com.bux.ivp.command.validation.ValidationResult;
import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanStatus;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.PlanCreatedEvent;
import com.bux.ivp.event.publisher.IvpEventPublisher;
import com.bux.ivp.properties.IvpLimitsProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CreatePlanUseCaseTest {

    @Mock
    private PlanRepository planRepository;
    @Mock
    private CommandValidator commandValidator;
    @Mock
    private IvpEventPublisher eventPublisher;

    private IvpLimitsProperties limits;
    private CreatePlanUseCase useCase;

    @BeforeEach
    void setUp() {
        limits = new IvpLimitsProperties(3, 20, new BigDecimal("100000"));
        useCase = new CreatePlanUseCase(planRepository, commandValidator, limits, eventPublisher);
    }

    @Test
    void execute_validCommand_persistsPlanAndPublishesEvent() {
        CreatePlanCommand command = validCommand();
        Plan savedPlan = savedPlan(command);

        when(commandValidator.validateCreatePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.existsByCommandId(command.commandId())).thenReturn(false);
        when(planRepository.countByUserIdAndStatus(command.userId(), PlanStatus.ACTIVE)).thenReturn(0L);
        when(planRepository.save(any(Plan.class))).thenReturn(savedPlan);

        useCase.execute(command);

        ArgumentCaptor<Plan> planCaptor = ArgumentCaptor.forClass(Plan.class);
        verify(planRepository).save(planCaptor.capture());
        Plan persisted = planCaptor.getValue();
        assertThat(persisted.getUserId()).isEqualTo(command.userId());
        assertThat(persisted.getName()).isEqualTo(command.name());
        assertThat(persisted.getExecutionDay()).isEqualTo(command.executionDay());
        assertThat(persisted.getStatus()).isEqualTo(PlanStatus.ACTIVE);
        assertThat(persisted.getCommandId()).isEqualTo(command.commandId());
        assertThat(persisted.getInvestments()).hasSize(1);

        ArgumentCaptor<PlanCreatedEvent> eventCaptor = ArgumentCaptor.forClass(PlanCreatedEvent.class);
        verify(eventPublisher).publishPlanCreated(eventCaptor.capture());
        PlanCreatedEvent event = eventCaptor.getValue();
        assertThat(event.planId()).isEqualTo(savedPlan.getPlanId());
        assertThat(event.userId()).isEqualTo(savedPlan.getUserId());
        assertThat(event.name()).isEqualTo(savedPlan.getName());
        assertThat(event.investments()).hasSize(1);
        assertThat(event.investments().getFirst().instrument()).isEqualTo("AAPL");
        assertThat(event.investments().getFirst().amount()).isEqualByComparingTo("100.00");
    }

    @Test
    void execute_invalidCommand_doesNotSaveOrPublish() {
        CreatePlanCommand command = validCommand();
        when(commandValidator.validateCreatePlan(command)).thenReturn(ValidationResult.invalid("name must not be blank"));

        useCase.execute(command);

        verify(planRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanCreated(any());
    }

    @Test
    void execute_duplicateCommandId_isIdempotentAndDoesNotSaveOrPublish() {
        CreatePlanCommand command = validCommand();
        when(commandValidator.validateCreatePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.existsByCommandId(command.commandId())).thenReturn(true);

        useCase.execute(command);

        verify(planRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanCreated(any());
    }

    @Test
    void execute_maxActivePlansExceeded_doesNotSaveOrPublish() {
        CreatePlanCommand command = validCommand();
        when(commandValidator.validateCreatePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.existsByCommandId(command.commandId())).thenReturn(false);
        when(planRepository.countByUserIdAndStatus(command.userId(), PlanStatus.ACTIVE)).thenReturn(3L);

        useCase.execute(command);

        verify(planRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanCreated(any());
    }

    @Test
    void execute_concurrentDuplicate_dataIntegrityViolationIsHandledGracefully() {
        CreatePlanCommand command = validCommand();
        when(commandValidator.validateCreatePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.existsByCommandId(command.commandId())).thenReturn(false);
        when(planRepository.countByUserIdAndStatus(command.userId(), PlanStatus.ACTIVE)).thenReturn(0L);
        when(planRepository.save(any(Plan.class))).thenThrow(new DataIntegrityViolationException("duplicate key"));

        useCase.execute(command);

        verify(eventPublisher, never()).publishPlanCreated(any());
    }

    private CreatePlanCommand validCommand() {
        return new CreatePlanCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "Monthly Tech",
                15,
                List.of(new CreatePlanCommand.Investment("AAPL", new BigDecimal("100.00")))
        );
    }

    private Plan savedPlan(CreatePlanCommand command) {
        Plan plan = Plan.builder()
                .planId(UUID.randomUUID())
                .userId(command.userId())
                .name(command.name())
                .executionDay(command.executionDay())
                .status(PlanStatus.ACTIVE)
                .commandId(command.commandId())
                .createdAt(Instant.now())
                .build();
        plan.addInvestment(com.bux.ivp.domain.model.PlanInvestment.builder()
                .instrument("AAPL")
                .amount(new BigDecimal("100.00"))
                .build());
        return plan;
    }
}
