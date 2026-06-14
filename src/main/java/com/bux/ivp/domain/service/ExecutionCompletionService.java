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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Checks whether all orders in a given execution have reached a terminal state and, if so,
 * promotes the execution to its final status and publishes a {@link PlanExecutionCompletedEvent}.
 *
 * <p>This service is intentionally package-accessible: only {@link OrderEventProcessor} should call it.
 * Callers must invoke this method within an active transaction so that the order status written
 * by the caller and the execution update performed here are committed atomically.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ExecutionCompletionService {

    private final PlanOrderRepository planOrderRepository;
    private final PlanExecutionRepository planExecutionRepository;
    private final IvpEventPublisher eventPublisher;

    /**
     * Attempts to complete the execution identified by {@code executionId}.
     * If any orders are still PENDING the method returns immediately without side effects.
     */
    public void tryComplete(UUID executionId) {
        List<PlanOrder> orders = planOrderRepository.findByExecutionId(executionId);
        boolean allResolved = orders.stream().noneMatch(o -> o.getStatus() == OrderStatus.PENDING);
        if (!allResolved) {
            return;
        }

        ExecutionStatus terminalStatus = resolveStatus(orders);

        Optional<PlanExecution> executionOptional = planExecutionRepository.findById(executionId);
        if (executionOptional.isEmpty()) {
            log.warn("Execution completion skipped: execution not found, executionId={}", executionId);
            return;
        }

        PlanExecution execution = executionOptional.get();
        if (execution.getStatus() != ExecutionStatus.PENDING) {
            log.info("Duplicate execution completion ignored: executionId={}", executionId);
            return;
        }

        execution.setStatus(terminalStatus);
        planExecutionRepository.save(execution);

        eventPublisher.publishPlanExecutionCompleted(new PlanExecutionCompletedEvent(
                execution.getExecutionId(),
                execution.getPlanId(),
                execution.getExecutionDate(),
                toEventResult(terminalStatus),
                Instant.now()
        ));
    }

    private ExecutionStatus resolveStatus(List<PlanOrder> orders) {
        if (orders.stream().allMatch(o -> o.getStatus() == OrderStatus.FILLED)) {
            return ExecutionStatus.FULLY_FILLED;
        }
        if (orders.stream().allMatch(o -> o.getStatus() == OrderStatus.REJECTED)) {
            return ExecutionStatus.FULLY_REJECTED;
        }
        return ExecutionStatus.PARTIALLY_FILLED;
    }

    private ExecutionResult toEventResult(ExecutionStatus status) {
        return switch (status) {
            case FULLY_FILLED     -> ExecutionResult.FULLY_FILLED;
            case PARTIALLY_FILLED -> ExecutionResult.PARTIALLY_FILLED;
            case FULLY_REJECTED   -> ExecutionResult.FULLY_REJECTED;
            case PENDING          -> throw new IllegalStateException(
                    "Cannot publish completion event for an execution still in PENDING state: " + status);
        };
    }
}
