package com.bux.ivp.command.dto;

import java.util.UUID;

/**
 * Inbound command to soft-delete an existing investment plan.
 *
 * <p>Deleting an already-deleted plan is a no-op (idempotent by status check).
 * Deleting a non-existent plan is handled gracefully (logged as WARN, no event emitted).
 */
public record DeletePlanCommand(
        UUID planId
) {}
