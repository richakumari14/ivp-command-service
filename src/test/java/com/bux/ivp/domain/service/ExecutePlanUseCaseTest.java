package com.bux.ivp.domain.service;

import com.bux.ivp.command.dto.CreateOrderCommand;
import com.bux.ivp.command.dto.ExecutePlanCommand;
import com.bux.ivp.command.publisher.OrderCommandPublisher;
import com.bux.ivp.command.validation.CommandValidator;
import com.bux.ivp.command.validation.ValidationResult;
import com.bux.ivp.domain.model.ExecutionStatus;
import com.bux.ivp.domain.model.OrderStatus;
import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanExecution;
import com.bux.ivp.domain.model.PlanInvestment;
import com.bux.ivp.domain.model.PlanOrder;
import com.bux.ivp.domain.model.PlanStatus;
import com.bux.ivp.domain.repository.PlanExecutionRepository;
import com.bux.ivp.domain.repository.PlanOrderRepository;
import com.bux.ivp.domain.repository.PlanRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ExecutePlanUseCaseTest {

    @Mock
    private PlanRepository planRepository;
    @Mock
    private PlanExecutionRepository planExecutionRepository;
    @Mock
    private PlanOrderRepository planOrderRepository;
    @Mock
    private CommandValidator commandValidator;
    @Mock
    private OrderCommandPublisher orderCommandPublisher;

    private ExecutePlanUseCase useCase;

    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 6, 15);

    @BeforeEach
    void setUp() {
        useCase = new ExecutePlanUseCase(
                planRepository, planExecutionRepository, planOrderRepository,
                commandValidator, orderCommandPublisher);
    }

    @Test
    void execute_invalidCommand_doesNotCreateExecutionOrPublishOrders() {
        ExecutePlanCommand command = command(UUID.randomUUID());
        when(commandValidator.validateExecutePlan(command)).thenReturn(ValidationResult.invalid("planId must not be null"));

        useCase.execute(command);

        verify(planExecutionRepository, never()).save(any());
        verify(planOrderRepository, never()).saveAll(any());
        verify(orderCommandPublisher, never()).publishCreateOrder(any());
    }

    @Test
    void execute_planNotFound_doesNotCreateExecutionOrPublishOrders() {
        ExecutePlanCommand command = command(UUID.randomUUID());
        when(commandValidator.validateExecutePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(command.planId())).thenReturn(Optional.empty());

        useCase.execute(command);

        verify(planExecutionRepository, never()).save(any());
        verify(planOrderRepository, never()).saveAll(any());
        verify(orderCommandPublisher, never()).publishCreateOrder(any());
    }

    @Test
    void execute_deletedPlan_doesNotCreateExecutionOrPublishOrders() {
        UUID planId = UUID.randomUUID();
        ExecutePlanCommand command = command(planId);
        Plan plan = planWithStatus(planId, PlanStatus.DELETED);

        when(commandValidator.validateExecutePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(planId)).thenReturn(Optional.of(plan));

        useCase.execute(command);

        verify(planExecutionRepository, never()).save(any());
        verify(planOrderRepository, never()).saveAll(any());
        verify(orderCommandPublisher, never()).publishCreateOrder(any());
    }

    @Test
    void execute_duplicateExecution_isSkipped() {
        UUID planId = UUID.randomUUID();
        ExecutePlanCommand command = command(planId);
        Plan plan = planWithStatus(planId, PlanStatus.ACTIVE);

        when(commandValidator.validateExecutePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(planId)).thenReturn(Optional.of(plan));
        when(planExecutionRepository.existsByPlanIdAndExecutionDate(planId, EXECUTION_DATE)).thenReturn(true);

        useCase.execute(command);

        verify(planExecutionRepository, never()).save(any());
        verify(planOrderRepository, never()).saveAll(any());
        verify(orderCommandPublisher, never()).publishCreateOrder(any());
    }

    @Test
    void execute_concurrentDuplicate_dataIntegrityViolationHandledGracefully() {
        UUID planId = UUID.randomUUID();
        ExecutePlanCommand command = command(planId);
        Plan plan = planWithInvestments(planId, UUID.randomUUID());

        when(commandValidator.validateExecutePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(planId)).thenReturn(Optional.of(plan));
        when(planExecutionRepository.existsByPlanIdAndExecutionDate(planId, EXECUTION_DATE)).thenReturn(false);
        when(planExecutionRepository.save(any(PlanExecution.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate key"));

        useCase.execute(command);

        verify(planOrderRepository, never()).saveAll(any());
        verify(orderCommandPublisher, never()).publishCreateOrder(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void execute_validCommand_createsExecutionSavesOrdersAndPublishesCommands() {
        UUID planId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        ExecutePlanCommand command = command(planId);
        Plan plan = planWithInvestments(planId, userId);

        when(commandValidator.validateExecutePlan(command)).thenReturn(ValidationResult.valid());
        when(planRepository.findById(planId)).thenReturn(Optional.of(plan));
        when(planExecutionRepository.existsByPlanIdAndExecutionDate(planId, EXECUTION_DATE)).thenReturn(false);
        when(planExecutionRepository.save(any(PlanExecution.class))).thenAnswer(inv -> inv.getArgument(0));
        when(planOrderRepository.saveAll(any())).thenAnswer(inv -> inv.getArgument(0));

        useCase.execute(command);

        ArgumentCaptor<PlanExecution> executionCaptor = ArgumentCaptor.forClass(PlanExecution.class);
        verify(planExecutionRepository).save(executionCaptor.capture());
        PlanExecution savedExecution = executionCaptor.getValue();
        assertThat(savedExecution.getPlanId()).isEqualTo(planId);
        assertThat(savedExecution.getExecutionDate()).isEqualTo(EXECUTION_DATE);
        assertThat(savedExecution.getStatus()).isEqualTo(ExecutionStatus.PENDING);

        ArgumentCaptor<List<PlanOrder>> ordersCaptor = ArgumentCaptor.forClass(List.class);
        verify(planOrderRepository).saveAll(ordersCaptor.capture());
        List<PlanOrder> orders = ordersCaptor.getValue();
        assertThat(orders).hasSize(2);
        assertThat(orders).allMatch(o -> o.getPlanId().equals(planId));
        assertThat(orders).allMatch(o -> o.getStatus() == OrderStatus.PENDING);
        assertThat(orders).allMatch(o -> o.getExecutionId().equals(savedExecution.getExecutionId()));

        ArgumentCaptor<CreateOrderCommand> commandCaptor = ArgumentCaptor.forClass(CreateOrderCommand.class);
        verify(orderCommandPublisher, times(2)).publishCreateOrder(commandCaptor.capture());
        List<CreateOrderCommand> publishedCommands = commandCaptor.getAllValues();
        assertThat(publishedCommands).extracting(CreateOrderCommand::userId).containsOnly(userId);
        assertThat(publishedCommands).extracting(CreateOrderCommand::orderDirection).containsOnly("BUY");
        assertThat(publishedCommands).extracting(CreateOrderCommand::instrument)
                .containsExactlyInAnyOrder("AAPL", "GOOGL");
    }

    private ExecutePlanCommand command(UUID planId) {
        return new ExecutePlanCommand(planId, EXECUTION_DATE);
    }

    private Plan planWithStatus(UUID planId, PlanStatus status) {
        return Plan.builder()
                .planId(planId)
                .userId(UUID.randomUUID())
                .name("Test Plan")
                .executionDay(15)
                .status(status)
                .commandId(UUID.randomUUID())
                .build();
    }

    private Plan planWithInvestments(UUID planId, UUID userId) {
        Plan plan = Plan.builder()
                .planId(planId)
                .userId(userId)
                .name("Test Plan")
                .executionDay(15)
                .status(PlanStatus.ACTIVE)
                .commandId(UUID.randomUUID())
                .build();
        plan.addInvestment(PlanInvestment.builder().instrument("AAPL").amount(new BigDecimal("100.00")).build());
        plan.addInvestment(PlanInvestment.builder().instrument("GOOGL").amount(new BigDecimal("50.00")).build());
        return plan;
    }
}
