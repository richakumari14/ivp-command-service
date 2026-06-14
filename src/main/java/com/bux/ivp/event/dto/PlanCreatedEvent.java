package com.bux.ivp.event.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Outbound event published to {@code ivp-events} after a plan is successfully created.
 */
public record PlanCreatedEvent(
        UUID planId,
        UUID userId,
        String name,
        int executionDay,
        List<InvestmentDetail> investments,
        Instant createdAt
) {

    public record InvestmentDetail(String instrument, BigDecimal amount) {}
}
