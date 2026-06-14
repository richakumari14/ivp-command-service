package com.bux.ivp.domain.service;

import com.bux.ivp.command.dto.DeletePlanCommand;
import com.bux.ivp.command.validation.CommandValidator;
import com.bux.ivp.command.validation.ValidationResult;
import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanStatus;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.PlanDeletedEvent;
import com.bux.ivp.event.publisher.IvpEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;

/**
 * Handles the {@code DeletePlan} command: validates, soft-deletes the plan,
 * and publishes a {@link PlanDeletedEvent}.
 *
 * <p>Already-deleted plans and unknown planIds are handled gracefully without emitting an event.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DeletePlanUseCase {

    private final PlanRepository planRepository;
    private final CommandValidator commandValidator;
    private final IvpEventPublisher eventPublisher;

    @Transactional
    public void execute(DeletePlanCommand command) {
        ValidationResult validation = commandValidator.validateDeletePlan(command);
        if (!validation.isValid()) {
            log.warn("DeletePlan validation failed: {}", validation.reason());
            return;
        }

        Optional<Plan> planOptional = planRepository.findById(command.planId());
        if (planOptional.isEmpty()) {
            log.warn("DeletePlan ignored: plan not found, planId={}", command.planId());
            return;
        }

        Plan plan = planOptional.get();
        if (plan.getStatus() == PlanStatus.DELETED) {
            log.info("Duplicate DeletePlan ignored: planId={} already deleted", command.planId());
            return;
        }

        plan.setStatus(PlanStatus.DELETED);
        planRepository.save(plan);

        eventPublisher.publishPlanDeleted(new PlanDeletedEvent(
                plan.getPlanId(),
                plan.getUserId(),
                Instant.now()
        ));
    }
}
