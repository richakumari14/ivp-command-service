package com.bux.ivp.domain.service;

import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.validation.CommandValidator;
import com.bux.ivp.command.validation.ValidationResult;
import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanInvestment;
import com.bux.ivp.domain.model.PlanStatus;
import com.bux.ivp.domain.repository.PlanRepository;
import com.bux.ivp.event.dto.PlanCreatedEvent;
import com.bux.ivp.event.publisher.IvpEventPublisher;
import com.bux.ivp.properties.IvpLimitsProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Handles the {@code CreatePlan} command: validates, enforces limits, persists the plan,
 * and publishes a {@link PlanCreatedEvent}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CreatePlanUseCase {

    private final PlanRepository planRepository;
    private final CommandValidator commandValidator;
    private final IvpLimitsProperties limits;
    private final IvpEventPublisher eventPublisher;

    @Transactional
    public void execute(CreatePlanCommand command) {
        ValidationResult validation = commandValidator.validateCreatePlan(command);
        if (!validation.isValid()) {
            log.warn("CreatePlan validation failed: {}", validation.reason());
            return;
        }

        if (planRepository.existsByCommandId(command.commandId())) {
            log.info("Duplicate CreatePlan ignored: commandId={}", command.commandId());
            return;
        }

        long activePlanCount = planRepository.countByUserIdAndStatus(command.userId(), PlanStatus.ACTIVE);
        if (activePlanCount >= limits.maxActivePlansPerUser()) {
            log.warn("CreatePlan rejected: max active plans per user exceeded for userId={}", command.userId());
            return;
        }

        Plan plan = buildPlan(command);

        try {
            plan = planRepository.save(plan);
        } catch (DataIntegrityViolationException ex) {
            log.info("Duplicate CreatePlan ignored (concurrent): commandId={}", command.commandId());
            return;
        }

        eventPublisher.publishPlanCreated(toPlanCreatedEvent(plan));
    }

    private Plan buildPlan(CreatePlanCommand command) {
        Plan plan = Plan.builder()
                .planId(UUID.randomUUID())
                .userId(command.userId())
                .name(command.name())
                .executionDay(command.executionDay())
                .status(PlanStatus.ACTIVE)
                .commandId(command.commandId())
                .build();

        for (CreatePlanCommand.Investment investment : command.investments()) {
            plan.addInvestment(PlanInvestment.builder()
                    .instrument(investment.instrument())
                    .amount(investment.amount())
                    .build());
        }

        return plan;
    }

    private PlanCreatedEvent toPlanCreatedEvent(Plan plan) {
        return new PlanCreatedEvent(
                plan.getPlanId(),
                plan.getUserId(),
                plan.getName(),
                plan.getExecutionDay(),
                plan.getInvestments().stream()
                        .map(inv -> new PlanCreatedEvent.InvestmentDetail(inv.getInstrument(), inv.getAmount()))
                        .toList(),
                plan.getCreatedAt()
        );
    }
}
