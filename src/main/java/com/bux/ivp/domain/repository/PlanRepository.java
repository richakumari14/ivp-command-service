package com.bux.ivp.domain.repository;

import com.bux.ivp.domain.model.Plan;
import com.bux.ivp.domain.model.PlanStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface PlanRepository extends JpaRepository<Plan, UUID> {

    /** Used to detect duplicate CreatePlan commands (idempotency check). */
    boolean existsByCommandId(UUID commandId);

    Optional<Plan> findByCommandId(UUID commandId);

    /** Used to enforce the max-active-plans-per-user business limit. */
    long countByUserIdAndStatus(UUID userId, PlanStatus status);
}
