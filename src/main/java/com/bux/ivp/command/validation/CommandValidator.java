package com.bux.ivp.command.validation;

import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.dto.DeletePlanCommand;
import com.bux.ivp.command.dto.ExecutePlanCommand;
import com.bux.ivp.properties.IvpLimitsProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

/**
 * Stateless validation of inbound command payloads.
 * Database-dependent checks (idempotency, per-user limits) are handled by the respective use-case classes.
 */
@Component
@RequiredArgsConstructor
public class CommandValidator {

    private static final int MIN_EXECUTION_DAY = 1;
    private static final int MAX_EXECUTION_DAY = 31;

    private final IvpLimitsProperties limits;

    public ValidationResult validateCreatePlan(CreatePlanCommand command) {
        if (command == null) {
            return ValidationResult.invalid("command must not be null");
        }
        if (command.commandId() == null) {
            return ValidationResult.invalid("commandId must not be null");
        }
        if (command.userId() == null) {
            return ValidationResult.invalid("userId must not be null");
        }
        if (command.name() == null || command.name().isBlank()) {
            return ValidationResult.invalid("name must not be null or blank");
        }
        if (command.executionDay() < MIN_EXECUTION_DAY || command.executionDay() > MAX_EXECUTION_DAY) {
            return ValidationResult.invalid("executionDay must be between 1 and 31");
        }
        if (command.investments() == null || command.investments().isEmpty()) {
            return ValidationResult.invalid("investments must not be null or empty");
        }
        if (command.investments().size() > limits.maxInvestmentsPerPlan()) {
            return ValidationResult.invalid("investments exceed max allowed per plan");
        }

        BigDecimal totalAmount = BigDecimal.ZERO;
        for (CreatePlanCommand.Investment investment : command.investments()) {
            if (investment.instrument() == null || investment.instrument().isBlank()) {
                return ValidationResult.invalid("investment instrument must not be null or blank");
            }
            if (investment.amount() == null || investment.amount().compareTo(BigDecimal.ZERO) <= 0) {
                return ValidationResult.invalid("investment amount must be greater than zero");
            }
            totalAmount = totalAmount.add(investment.amount());
        }

        if (totalAmount.compareTo(limits.maxTotalInvestmentAmount()) > 0) {
            return ValidationResult.invalid("total investment amount exceeds maximum allowed");
        }

        return ValidationResult.valid();
    }

    public ValidationResult validateDeletePlan(DeletePlanCommand command) {
        if (command == null) {
            return ValidationResult.invalid("command must not be null");
        }
        if (command.planId() == null) {
            return ValidationResult.invalid("planId must not be null");
        }
        return ValidationResult.valid();
    }

    public ValidationResult validateExecutePlan(ExecutePlanCommand command) {
        if (command == null) {
            return ValidationResult.invalid("command must not be null");
        }
        if (command.planId() == null) {
            return ValidationResult.invalid("planId must not be null");
        }
        if (command.executionDate() == null) {
            return ValidationResult.invalid("executionDate must not be null");
        }
        return ValidationResult.valid();
    }
}
