package com.bux.ivp.domain.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/**
 * Represents one execution cycle of a plan for a specific calendar date.
 *
 * <p>The unique constraint on {@code (plan_id, execution_date)} is the primary idempotency guard
 * for {@code ExecutePlan} commands: a duplicate command for the same plan + date will trigger a
 * {@code DataIntegrityViolationException} which is caught by the handler and treated as a no-op.
 */
@Entity
@Table(
        name = "plan_executions",
        uniqueConstraints = @UniqueConstraint(
                name = "uc_executions_plan_date",
                columnNames = {"plan_id", "execution_date"}
        )
)
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PlanExecution {

    @Id
    @Column(name = "execution_id", nullable = false, updatable = false)
    private UUID executionId;

    @Column(name = "plan_id", nullable = false, updatable = false)
    private UUID planId;

    @Column(name = "execution_date", nullable = false, updatable = false)
    private LocalDate executionDate;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 24)
    private ExecutionStatus status;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;
}
