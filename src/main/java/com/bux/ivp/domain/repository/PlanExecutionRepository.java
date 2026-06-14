package com.bux.ivp.domain.repository;

import com.bux.ivp.domain.model.PlanExecution;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;

public interface PlanExecutionRepository extends JpaRepository<PlanExecution, UUID> {

    /** Used to detect duplicate ExecutePlan commands for the same plan + date (idempotency). */
    boolean existsByPlanIdAndExecutionDate(UUID planId, LocalDate executionDate);

    Optional<PlanExecution> findByPlanIdAndExecutionDate(UUID planId, LocalDate executionDate);
}
