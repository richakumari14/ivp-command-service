package com.bux.ivp.event.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Outbound event published to {@code ivp-events} when an individual order is filled.
 * One event is emitted per {@code OrderExecutedEvent} received from the Order Domain.
 */
public record PlanOrderFilledEvent(
        UUID orderId,
        UUID planId,
        UUID executionId,
        String instrument,
        BigDecimal amount,
        Instant filledAt
) {}
