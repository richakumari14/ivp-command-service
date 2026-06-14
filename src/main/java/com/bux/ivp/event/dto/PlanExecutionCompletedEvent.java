package com.bux.ivp.event.dto;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/**
 * Outbound event published to {@code ivp-events} once every order in an execution has reached a
 * terminal state (FILLED or REJECTED).
 *
 * <p>{@code result} carries the execution outcome as {@link ExecutionResult}, which intentionally
 * contains only terminal values and has no dependency on internal domain types.
 */
public record PlanExecutionCompletedEvent(
        UUID executionId,
        UUID planId,
        LocalDate executionDate,
        ExecutionResult result,
        Instant completedAt
) {}
