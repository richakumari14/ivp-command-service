package com.bux.ivp.command.dto;

import java.time.LocalDate;
import java.util.UUID;

/**
 * Inbound command to trigger a single execution cycle for a plan on a given date.
 *
 * <p>Idempotency is enforced by the unique constraint on {@code (planId, executionDate)} in the
 * {@code plan_executions} table — a duplicate command for the same plan + date is silently skipped.
 */
public record ExecutePlanCommand(
        UUID planId,
        LocalDate executionDate
) {}
