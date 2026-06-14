package com.bux.ivp.event.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Outbound event published to {@code ivp-events} when an individual order is rejected.
 * One event is emitted per {@code OrderFailedEvent} received from the Order Domain.
 */
public record PlanOrderRejectedEvent(
        UUID orderId,
        UUID planId,
        UUID executionId,
        String instrument,
        BigDecimal amount,
        String failureReason,
        Instant rejectedAt
) {}
