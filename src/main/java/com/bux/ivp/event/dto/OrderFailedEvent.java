package com.bux.ivp.event.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Inbound event from the Order Domain — signals that an order was rejected.
 *
 * <p>The {@code failureReason} is persisted on the {@link com.bux.ivp.domain.model.PlanOrder} and
 * forwarded in the outbound {@link PlanOrderRejectedEvent} for downstream observability.
 */
public record OrderFailedEvent(
        UUID orderId,
        String failureReason,
        Instant failedAt
) {}
