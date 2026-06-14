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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Handles the {@code ExecutePlan} command: creates a {@link PlanExecution}, persists one
 * {@link PlanOrder} per investment, and publishes a {@link CreateOrderCommand} for each.
 *
 * <p>Duplicate commands for the same {@code planId} + {@code executionDate} are silently skipped.
 * Deleted or unknown plans are handled gracefully without publishing orders.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ExecutePlanUseCase {

    private static final String ORDER_DIRECTION_BUY = "BUY";

    private final PlanRepository planRepository;
    private final PlanExecutionRepository planExecutionRepository;
    private final PlanOrderRepository planOrderRepository;
    private final CommandValidator commandValidator;
    private final OrderCommandPublisher orderCommandPublisher;

    @Transactional
    public void execute(ExecutePlanCommand command) {
        ValidationResult validation = commandValidator.validateExecutePlan(command);
        if (!validation.isValid()) {
            log.warn("ExecutePlan validation failed: {}", validation.reason());
            return;
        }

        Optional<Plan> planOptional = planRepository.findById(command.planId());
        if (planOptional.isEmpty()) {
            log.warn("ExecutePlan ignored: plan not found, planId={}", command.planId());
            return;
        }

        Plan plan = planOptional.get();
        if (plan.getStatus() == PlanStatus.DELETED) {
            log.warn("ExecutePlan ignored: plan is deleted, planId={}", command.planId());
            return;
        }

        if (planExecutionRepository.existsByPlanIdAndExecutionDate(command.planId(), command.executionDate())) {
            log.info("Duplicate ExecutePlan ignored: planId={}, executionDate={}",
                    command.planId(), command.executionDate());
            return;
        }

        UUID executionId = UUID.randomUUID();
        PlanExecution execution = PlanExecution.builder()
                .executionId(executionId)
                .planId(command.planId())
                .executionDate(command.executionDate())
                .status(ExecutionStatus.PENDING)
                .build();

        try {
            planExecutionRepository.save(execution);
        } catch (DataIntegrityViolationException ex) {
            log.info("Duplicate ExecutePlan ignored (concurrent): planId={}, executionDate={}",
                    command.planId(), command.executionDate());
            return;
        }

        List<PlanOrder> orders = buildOrders(plan, executionId);
        planOrderRepository.saveAll(orders);

        for (PlanOrder order : orders) {
            orderCommandPublisher.publishCreateOrder(toCreateOrderCommand(order, plan.getUserId()));
        }
    }

    private List<PlanOrder> buildOrders(Plan plan, UUID executionId) {
        return plan.getInvestments().stream()
                .map(investment -> buildOrder(plan.getPlanId(), executionId, investment))
                .toList();
    }

    private PlanOrder buildOrder(UUID planId, UUID executionId, PlanInvestment investment) {
        return PlanOrder.builder()
                .orderId(UUID.randomUUID())
                .executionId(executionId)
                .planId(planId)
                .instrument(investment.getInstrument())
                .amount(investment.getAmount())
                .status(OrderStatus.PENDING)
                .build();
    }

    private CreateOrderCommand toCreateOrderCommand(PlanOrder order, UUID userId) {
        return new CreateOrderCommand(
                order.getOrderId(),
                userId,
                order.getInstrument(),
                order.getAmount(),
                ORDER_DIRECTION_BUY
        );
    }
}
