package com.bux.ivp.domain.model;

/**
 * Lifecycle states of a plan execution cycle.
 *
 * <ul>
 *   <li>{@link #PENDING} – orders have been submitted but not all are resolved yet.</li>
 *   <li>{@link #FULLY_FILLED} – all orders executed successfully.</li>
 *   <li>{@link #PARTIALLY_FILLED} – some orders executed, some failed.</li>
 *   <li>{@link #FULLY_REJECTED} – all orders failed/rejected.</li>
 * </ul>
 */
public enum ExecutionStatus {
    PENDING,
    FULLY_FILLED,
    PARTIALLY_FILLED,
    FULLY_REJECTED
}
