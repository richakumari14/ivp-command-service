package com.bux.ivp.domain.service;

import com.bux.ivp.domain.model.ExecutionStatus;
import com.bux.ivp.domain.model.OrderStatus;
import com.bux.ivp.domain.model.PlanExecution;
import com.bux.ivp.domain.model.PlanOrder;
import com.bux.ivp.domain.repository.PlanExecutionRepository;
import com.bux.ivp.domain.repository.PlanOrderRepository;
import com.bux.ivp.event.dto.ExecutionResult;
import com.bux.ivp.event.dto.PlanExecutionCompletedEvent;
import com.bux.ivp.event.publisher.IvpEventPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ExecutionCompletionServiceTest {

    @Mock
    private PlanOrderRepository planOrderRepository;
    @Mock
    private PlanExecutionRepository planExecutionRepository;
    @Mock
    private IvpEventPublisher eventPublisher;

    private ExecutionCompletionService service;

    @BeforeEach
    void setUp() {
        service = new ExecutionCompletionService(planOrderRepository, planExecutionRepository, eventPublisher);
    }

    @Test
    void tryComplete_withPendingOrders_doesNotCompleteExecution() {
        UUID executionId = UUID.randomUUID();
        when(planOrderRepository.findByExecutionId(executionId)).thenReturn(List.of(
                order(OrderStatus.FILLED),
                order(OrderStatus.PENDING)
        ));

        service.tryComplete(executionId);

        verify(planExecutionRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanExecutionCompleted(any());
    }

    @Test
    void tryComplete_executionNotFound_doesNotPublish() {
        UUID executionId = UUID.randomUUID();
        when(planOrderRepository.findByExecutionId(executionId)).thenReturn(List.of(
                order(OrderStatus.FILLED)
        ));
        when(planExecutionRepository.findById(executionId)).thenReturn(Optional.empty());

        service.tryComplete(executionId);

        verify(planExecutionRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanExecutionCompleted(any());
    }

    @Test
    void tryComplete_executionAlreadyCompleted_isIdempotentAndDoesNotPublishAgain() {
        UUID executionId = UUID.randomUUID();
        PlanExecution execution = pendingExecution(executionId);
        execution.setStatus(ExecutionStatus.FULLY_FILLED);

        when(planOrderRepository.findByExecutionId(executionId)).thenReturn(List.of(
                order(OrderStatus.FILLED)
        ));
        when(planExecutionRepository.findById(executionId)).thenReturn(Optional.of(execution));

        service.tryComplete(executionId);

        verify(planExecutionRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanExecutionCompleted(any());
    }

    @Test
    void tryComplete_allOrdersFilled_completesAsFullyFilledAndPublishesEvent() {
        UUID executionId = UUID.randomUUID();
        UUID planId = UUID.randomUUID();
        LocalDate executionDate = LocalDate.of(2026, 6, 15);
        PlanExecution execution = pendingExecution(executionId, planId, executionDate);

        when(planOrderRepository.findByExecutionId(executionId)).thenReturn(List.of(
                order(OrderStatus.FILLED),
                order(OrderStatus.FILLED)
        ));
        when(planExecutionRepository.findById(executionId)).thenReturn(Optional.of(execution));
        when(planExecutionRepository.save(execution)).thenReturn(execution);

        service.tryComplete(executionId);

        assertThat(execution.getStatus()).isEqualTo(ExecutionStatus.FULLY_FILLED);
        verify(planExecutionRepository).save(execution);

        PlanExecutionCompletedEvent event = captureCompletedEvent();
        assertThat(event.executionId()).isEqualTo(executionId);
        assertThat(event.planId()).isEqualTo(planId);
        assertThat(event.executionDate()).isEqualTo(executionDate);
        assertThat(event.result()).isEqualTo(ExecutionResult.FULLY_FILLED);
        assertThat(event.completedAt()).isNotNull();
    }

    @Test
    void tryComplete_allOrdersRejected_completesAsFullyRejectedAndPublishesEvent() {
        UUID executionId = UUID.randomUUID();
        PlanExecution execution = pendingExecution(executionId);

        when(planOrderRepository.findByExecutionId(executionId)).thenReturn(List.of(
                order(OrderStatus.REJECTED),
                order(OrderStatus.REJECTED)
        ));
        when(planExecutionRepository.findById(executionId)).thenReturn(Optional.of(execution));
        when(planExecutionRepository.save(execution)).thenReturn(execution);

        service.tryComplete(executionId);

        assertThat(execution.getStatus()).isEqualTo(ExecutionStatus.FULLY_REJECTED);
        assertThat(captureCompletedEvent().result()).isEqualTo(ExecutionResult.FULLY_REJECTED);
    }

    @Test
    void tryComplete_mixedOrderOutcomes_completesAsPartiallyFilledAndPublishesEvent() {
        UUID executionId = UUID.randomUUID();
        PlanExecution execution = pendingExecution(executionId);

        when(planOrderRepository.findByExecutionId(executionId)).thenReturn(List.of(
                order(OrderStatus.FILLED),
                order(OrderStatus.REJECTED)
        ));
        when(planExecutionRepository.findById(executionId)).thenReturn(Optional.of(execution));
        when(planExecutionRepository.save(execution)).thenReturn(execution);

        service.tryComplete(executionId);

        assertThat(execution.getStatus()).isEqualTo(ExecutionStatus.PARTIALLY_FILLED);
        assertThat(captureCompletedEvent().result()).isEqualTo(ExecutionResult.PARTIALLY_FILLED);
    }

    private PlanExecutionCompletedEvent captureCompletedEvent() {
        ArgumentCaptor<PlanExecutionCompletedEvent> captor =
                ArgumentCaptor.forClass(PlanExecutionCompletedEvent.class);
        verify(eventPublisher).publishPlanExecutionCompleted(captor.capture());
        return captor.getValue();
    }

    private PlanOrder order(OrderStatus status) {
        return PlanOrder.builder()
                .orderId(UUID.randomUUID())
                .executionId(UUID.randomUUID())
                .planId(UUID.randomUUID())
                .instrument("AAPL")
                .amount(new BigDecimal("100.00"))
                .status(status)
                .build();
    }

    private PlanExecution pendingExecution(UUID executionId) {
        return pendingExecution(executionId, UUID.randomUUID(), LocalDate.of(2026, 6, 15));
    }

    private PlanExecution pendingExecution(UUID executionId, UUID planId, LocalDate executionDate) {
        return PlanExecution.builder()
                .executionId(executionId)
                .planId(planId)
                .executionDate(executionDate)
                .status(ExecutionStatus.PENDING)
                .build();
    }
}
