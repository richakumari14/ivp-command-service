package com.bux.ivp.domain.service;

import com.bux.ivp.domain.model.OrderStatus;
import com.bux.ivp.domain.model.PlanOrder;
import com.bux.ivp.domain.repository.PlanOrderRepository;
import com.bux.ivp.event.dto.OrderExecutedEvent;
import com.bux.ivp.event.dto.OrderFailedEvent;
import com.bux.ivp.event.dto.PlanOrderFilledEvent;
import com.bux.ivp.event.dto.PlanOrderRejectedEvent;
import com.bux.ivp.event.publisher.IvpEventPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderEventProcessorTest {

    @Mock
    private PlanOrderRepository planOrderRepository;
    @Mock
    private IvpEventPublisher eventPublisher;
    @Mock
    private ExecutionCompletionService executionCompletionService;

    private OrderEventProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new OrderEventProcessor(planOrderRepository, eventPublisher, executionCompletionService);
    }

    // ── handleOrderExecuted ──────────────────────────────────────────────────

    @Test
    void handleOrderExecuted_orderNotFound_doesNotSaveOrPublish() {
        OrderExecutedEvent event = new OrderExecutedEvent(UUID.randomUUID(), Instant.now());
        when(planOrderRepository.findById(event.orderId())).thenReturn(Optional.empty());

        processor.handleOrderExecuted(event);

        verify(planOrderRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanOrderFilled(any());
        verify(executionCompletionService, never()).tryComplete(any());
    }

    @Test
    void handleOrderExecuted_orderAlreadyFilled_isDuplicateAndIgnored() {
        UUID orderId = UUID.randomUUID();
        PlanOrder order = pendingOrder(orderId);
        order.setStatus(OrderStatus.FILLED);
        when(planOrderRepository.findById(orderId)).thenReturn(Optional.of(order));

        processor.handleOrderExecuted(new OrderExecutedEvent(orderId, Instant.now()));

        verify(planOrderRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanOrderFilled(any());
        verify(executionCompletionService, never()).tryComplete(any());
    }

    @Test
    void handleOrderExecuted_pendingOrder_marksFilledPublishesEventAndTriggersCompletion() {
        UUID orderId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        PlanOrder order = pendingOrder(orderId, executionId);
        Instant executedAt = Instant.now();

        when(planOrderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(planOrderRepository.save(order)).thenReturn(order);

        processor.handleOrderExecuted(new OrderExecutedEvent(orderId, executedAt));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.FILLED);
        verify(planOrderRepository).save(order);

        ArgumentCaptor<PlanOrderFilledEvent> captor = ArgumentCaptor.forClass(PlanOrderFilledEvent.class);
        verify(eventPublisher).publishPlanOrderFilled(captor.capture());
        PlanOrderFilledEvent event = captor.getValue();
        assertThat(event.orderId()).isEqualTo(orderId);
        assertThat(event.planId()).isEqualTo(order.getPlanId());
        assertThat(event.executionId()).isEqualTo(executionId);
        assertThat(event.instrument()).isEqualTo(order.getInstrument());
        assertThat(event.amount()).isEqualByComparingTo(order.getAmount());
        assertThat(event.filledAt()).isEqualTo(executedAt);

        verify(executionCompletionService).tryComplete(executionId);
    }

    // ── handleOrderFailed ────────────────────────────────────────────────────

    @Test
    void handleOrderFailed_orderNotFound_doesNotSaveOrPublish() {
        OrderFailedEvent event = new OrderFailedEvent(UUID.randomUUID(), "Insufficient funds", Instant.now());
        when(planOrderRepository.findById(event.orderId())).thenReturn(Optional.empty());

        processor.handleOrderFailed(event);

        verify(planOrderRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanOrderRejected(any());
        verify(executionCompletionService, never()).tryComplete(any());
    }

    @Test
    void handleOrderFailed_orderAlreadyRejected_isDuplicateAndIgnored() {
        UUID orderId = UUID.randomUUID();
        PlanOrder order = pendingOrder(orderId);
        order.setStatus(OrderStatus.REJECTED);
        when(planOrderRepository.findById(orderId)).thenReturn(Optional.of(order));

        processor.handleOrderFailed(new OrderFailedEvent(orderId, "reason", Instant.now()));

        verify(planOrderRepository, never()).save(any());
        verify(eventPublisher, never()).publishPlanOrderRejected(any());
        verify(executionCompletionService, never()).tryComplete(any());
    }

    @Test
    void handleOrderFailed_pendingOrder_marksRejectedPublishesEventAndTriggersCompletion() {
        UUID orderId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        PlanOrder order = pendingOrder(orderId, executionId);
        String failureReason = "Insufficient funds";
        Instant failedAt = Instant.now();

        when(planOrderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(planOrderRepository.save(order)).thenReturn(order);

        processor.handleOrderFailed(new OrderFailedEvent(orderId, failureReason, failedAt));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.REJECTED);
        assertThat(order.getFailureReason()).isEqualTo(failureReason);
        verify(planOrderRepository).save(order);

        ArgumentCaptor<PlanOrderRejectedEvent> captor = ArgumentCaptor.forClass(PlanOrderRejectedEvent.class);
        verify(eventPublisher).publishPlanOrderRejected(captor.capture());
        PlanOrderRejectedEvent event = captor.getValue();
        assertThat(event.orderId()).isEqualTo(orderId);
        assertThat(event.planId()).isEqualTo(order.getPlanId());
        assertThat(event.executionId()).isEqualTo(executionId);
        assertThat(event.instrument()).isEqualTo(order.getInstrument());
        assertThat(event.amount()).isEqualByComparingTo(order.getAmount());
        assertThat(event.failureReason()).isEqualTo(failureReason);
        assertThat(event.rejectedAt()).isEqualTo(failedAt);

        verify(executionCompletionService).tryComplete(executionId);
    }

    private PlanOrder pendingOrder(UUID orderId) {
        return pendingOrder(orderId, UUID.randomUUID());
    }

    private PlanOrder pendingOrder(UUID orderId, UUID executionId) {
        return PlanOrder.builder()
                .orderId(orderId)
                .executionId(executionId)
                .planId(UUID.randomUUID())
                .instrument("AAPL")
                .amount(new BigDecimal("100.00"))
                .status(OrderStatus.PENDING)
                .build();
    }
}
