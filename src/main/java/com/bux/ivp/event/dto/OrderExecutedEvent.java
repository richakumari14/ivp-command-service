package com.bux.ivp.event.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Inbound event from the Order Domain — signals that an order was executed successfully.
 *
 * <p>The IVP service uses {@code orderId} to look up the corresponding {@link com.bux.ivp.domain.model.PlanOrder}
 * and retrieve {@code executionId} / {@code planId} for correlation. No additional fields from the
 * Order Domain are required for correctness.
 */
public record OrderExecutedEvent(
        UUID orderId,
        Instant executedAt
) {}
