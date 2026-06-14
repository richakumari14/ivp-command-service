package com.bux.ivp.event.dto;

/**
 * Public event contract for the outcome of a completed plan execution.
 *
 * <p>This enum belongs to the {@code ivp-events} API surface and is intentionally
 * decoupled from the internal {@code ExecutionStatus} domain enum, which also carries
 * the transient {@code PENDING} lifecycle state that must never appear in a published event.
 */
public enum ExecutionResult {
    FULLY_FILLED,
    PARTIALLY_FILLED,
    FULLY_REJECTED
}
