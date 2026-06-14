package com.bux.ivp.domain.model;

/**
 * Lifecycle states of an Investment Plan aggregate.
 * Soft-delete: plans are never physically removed from storage.
 */
public enum PlanStatus {
    ACTIVE,
    DELETED
}
