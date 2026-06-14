package com.bux.ivp.domain.repository;

import com.bux.ivp.domain.model.PlanOrder;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface PlanOrderRepository extends JpaRepository<PlanOrder, UUID> {

    /**
     * Returns all orders for a given execution — used by the completion-check logic to determine
     * whether all orders are resolved and what the overall {@code ExecutionStatus} should be.
     */
    List<PlanOrder> findByExecutionId(UUID executionId);
}
