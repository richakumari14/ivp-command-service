package com.bux.ivp.domain.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Aggregate root for the Investment Plan domain.
 *
 * <p>The {@code commandId} column serves as the idempotency key for {@code CreatePlan} commands:
 * the unique constraint ensures that a duplicate command is detected at the DB level even under
 * concurrent consumer threads.
 */
@Entity
@Table(
        name = "plans",
        uniqueConstraints = @UniqueConstraint(name = "uc_plans_command_id", columnNames = "command_id")
)
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Plan {

    @Id
    @Column(name = "plan_id", nullable = false, updatable = false)
    private UUID planId;

    @Column(name = "user_id", nullable = false, updatable = false)
    private UUID userId;

    @Column(name = "name", nullable = false)
    private String name;

    /** Day of month (1–31) on which the plan executes. */
    @Column(name = "execution_day", nullable = false, updatable = false)
    private int executionDay;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private PlanStatus status;

    /** Idempotency key sourced from the originating CreatePlan command. */
    @Column(name = "command_id", nullable = false, updatable = false, unique = true)
    private UUID commandId;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    /**
     * EAGER fetch is intentional: investment lists are bounded (≤ max-investments-per-plan) and
     * are always needed when processing an ExecutePlan command.
     */
    @Builder.Default
    @OneToMany(mappedBy = "plan", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.EAGER)
    private List<PlanInvestment> investments = new ArrayList<>();

    /** Convenience method that wires the bidirectional relationship before adding to the list. */
    public void addInvestment(PlanInvestment investment) {
        investment.setPlan(this);
        investments.add(investment);
    }
}
