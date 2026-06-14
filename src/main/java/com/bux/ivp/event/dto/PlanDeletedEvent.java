package com.bux.ivp.event.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Outbound event published to {@code ivp-events} after a plan is soft-deleted.
 */
public record PlanDeletedEvent(
        UUID planId,
        UUID userId,
        Instant deletedAt
) {}
