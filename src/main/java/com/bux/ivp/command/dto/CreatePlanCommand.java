package com.bux.ivp.command.dto;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/**
 * Inbound command to create a new investment plan.
 *
 * <p>{@code commandId} is the idempotency key — the producing system (API Service) must generate
 * a stable UUID per logical request so that at-least-once Kafka delivery does not create
 * duplicate plans.
 */
public record CreatePlanCommand(
        UUID commandId,
        UUID userId,
        String name,
        int executionDay,
        List<Investment> investments
) {

    /**
     * A single instrument / amount pair within the plan.
     * All amounts are denominated in EUR (the user's account base currency).
     */
    public record Investment(
            String instrument,
            BigDecimal amount
    ) {}
}
