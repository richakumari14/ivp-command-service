package com.bux.ivp.command.validation;

import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.dto.DeletePlanCommand;
import com.bux.ivp.command.dto.ExecutePlanCommand;
import com.bux.ivp.properties.IvpLimitsProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class CommandValidatorTest {

    private CommandValidator validator;

    @BeforeEach
    void setUp() {
        validator = new CommandValidator(new IvpLimitsProperties(50, 20, new BigDecimal("100000")));
    }

    @Test
    void validateCreatePlan_validCommand_isAccepted() {
        ValidationResult result = validator.validateCreatePlan(validCommand());

        assertThat(result.isValid()).isTrue();
    }

    @Test
    void validateCreatePlan_nullUserId_isRejected() {
        CreatePlanCommand command = validCommand(UUID.randomUUID(), null);

        assertThat(validator.validateCreatePlan(command).isValid()).isFalse();
    }

    @Test
    void validateCreatePlan_blankName_isRejected() {
        CreatePlanCommand command = validCommand(UUID.randomUUID(), UUID.randomUUID(), "  ", 15, singleInvestment());

        assertThat(validator.validateCreatePlan(command).isValid()).isFalse();
    }

    @Test
    void validateCreatePlan_emptyInvestments_isRejected() {
        CreatePlanCommand command = validCommand(UUID.randomUUID(), UUID.randomUUID(), "Plan", 15, List.of());

        assertThat(validator.validateCreatePlan(command).isValid()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 32})
    void validateCreatePlan_invalidExecutionDay_isRejected(int executionDay) {
        CreatePlanCommand command = validCommand(UUID.randomUUID(), UUID.randomUUID(), "Plan", executionDay, singleInvestment());

        assertThat(validator.validateCreatePlan(command).isValid()).isFalse();
    }

    @Test
    void validateCreatePlan_nonPositiveAmount_isRejected() {
        CreatePlanCommand command = validCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "Plan",
                15,
                List.of(new CreatePlanCommand.Investment("AAPL", BigDecimal.ZERO))
        );

        assertThat(validator.validateCreatePlan(command).isValid()).isFalse();
    }

    @Test
    void validateCreatePlan_blankInstrument_isRejected() {
        CreatePlanCommand command = validCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "Plan",
                15,
                List.of(new CreatePlanCommand.Investment("  ", new BigDecimal("100")))
        );

        assertThat(validator.validateCreatePlan(command).isValid()).isFalse();
    }

    @Test
    void validateDeletePlan_validCommand_isAccepted() {
        DeletePlanCommand command = new DeletePlanCommand(UUID.randomUUID());

        assertThat(validator.validateDeletePlan(command).isValid()).isTrue();
    }

    @Test
    void validateDeletePlan_nullPlanId_isRejected() {
        DeletePlanCommand command = new DeletePlanCommand(null);

        assertThat(validator.validateDeletePlan(command).isValid()).isFalse();
    }

    @Test
    void validateExecutePlan_validCommand_isAccepted() {
        ExecutePlanCommand command = new ExecutePlanCommand(
                UUID.randomUUID(), LocalDate.of(2026, 3, 1));

        assertThat(validator.validateExecutePlan(command).isValid()).isTrue();
    }

    @Test
    void validateExecutePlan_nullPlanId_isRejected() {
        ExecutePlanCommand command = new ExecutePlanCommand(
                null, LocalDate.of(2026, 3, 1));

        assertThat(validator.validateExecutePlan(command).isValid()).isFalse();
    }

    @Test
    void validateExecutePlan_nullExecutionDate_isRejected() {
        ExecutePlanCommand command = new ExecutePlanCommand(UUID.randomUUID(), null);

        assertThat(validator.validateExecutePlan(command).isValid()).isFalse();
    }

    private CreatePlanCommand validCommand() {
        return validCommand(UUID.randomUUID(), UUID.randomUUID());
    }

    private CreatePlanCommand validCommand(UUID commandId, UUID userId) {
        return validCommand(commandId, userId, "Monthly Tech", 15, singleInvestment());
    }

    private CreatePlanCommand validCommand(
            UUID commandId,
            UUID userId,
            String name,
            int executionDay,
            List<CreatePlanCommand.Investment> investments) {
        return new CreatePlanCommand(commandId, userId, name, executionDay, investments);
    }

    private List<CreatePlanCommand.Investment> singleInvestment() {
        return List.of(new CreatePlanCommand.Investment("AAPL", new BigDecimal("100")));
    }
}
