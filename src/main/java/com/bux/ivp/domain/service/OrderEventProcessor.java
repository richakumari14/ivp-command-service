package com.bux.ivp.domain.service;

import com.bux.ivp.domain.model.OrderStatus;
import com.bux.ivp.domain.model.PlanOrder;
import com.bux.ivp.domain.repository.PlanOrderRepository;
import com.bux.ivp.event.dto.OrderExecutedEvent;
import com.bux.ivp.event.dto.OrderFailedEvent;
import com.bux.ivp.event.dto.PlanOrderFilledEvent;
import com.bux.ivp.event.dto.PlanOrderRejectedEvent;
import com.bux.ivp.event.publisher.IvpEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;

/**
 * Processes inbound order lifecycle events ({@link OrderExecutedEvent}, {@link OrderFailedEvent}).
 *
 * <p>For each terminal outcome it updates the corresponding {@link PlanOrder}, publishes the
 * appropriate IVP event, and delegates to {@link ExecutionCompletionService} to check whether
 * all sibling orders have also settled.
 *
 * <p>Duplicate or unknown order events are handled gracefully without side effects.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventProcessor {

    private final PlanOrderRepository planOrderRepository;
    private final IvpEventPublisher eventPublisher;
    private final ExecutionCompletionService executionCompletionService;

    @Transactional
    public void handleOrderExecuted(OrderExecutedEvent event) {
        Optional<PlanOrder> orderOptional = planOrderRepository.findById(event.orderId());
        if (orderOptional.isEmpty()) {
            log.warn("OrderExecuted ignored: order not found, orderId={}", event.orderId());
            return;
        }

        PlanOrder order = orderOptional.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Duplicate OrderExecuted ignored: orderId={}", event.orderId());
            return;
        }

        order.setStatus(OrderStatus.FILLED);
        planOrderRepository.save(order);

        eventPublisher.publishPlanOrderFilled(toFilledEvent(order, event.executedAt()));
        executionCompletionService.tryComplete(order.getExecutionId());
    }

    @Transactional
    public void handleOrderFailed(OrderFailedEvent event) {
        Optional<PlanOrder> orderOptional = planOrderRepository.findById(event.orderId());
        if (orderOptional.isEmpty()) {
            log.warn("OrderFailed ignored: order not found, orderId={}", event.orderId());
            return;
        }

        PlanOrder order = orderOptional.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Duplicate OrderFailed ignored: orderId={}", event.orderId());
            return;
        }

        order.setStatus(OrderStatus.REJECTED);
        order.setFailureReason(event.failureReason());
        planOrderRepository.save(order);

        eventPublisher.publishPlanOrderRejected(toRejectedEvent(order, event.failedAt()));
        executionCompletionService.tryComplete(order.getExecutionId());
    }

    private PlanOrderFilledEvent toFilledEvent(PlanOrder order, Instant filledAt) {
        return new PlanOrderFilledEvent(
                order.getOrderId(),
                order.getPlanId(),
                order.getExecutionId(),
                order.getInstrument(),
                order.getAmount(),
                filledAt
        );
    }

    private PlanOrderRejectedEvent toRejectedEvent(PlanOrder order, Instant rejectedAt) {
        return new PlanOrderRejectedEvent(
                order.getOrderId(),
                order.getPlanId(),
                order.getExecutionId(),
                order.getInstrument(),
                order.getAmount(),
                order.getFailureReason(),
                rejectedAt
        );
    }
}
