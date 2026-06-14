package com.bux.ivp.command.dto;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Outbound command sent to the Order Domain to purchase a single instrument.
 *
 * <p>The IVP service generates {@code orderId} before publishing — the Order Domain echoes it back
 * in {@code OrderExecutedEvent} / {@code OrderFailedEvent}, enabling local correlation via the
 * {@code plan_orders} table.
 *
 * <p>{@code userId} is required by the Order Domain to associate the order with the correct user
 * account for settlement and audit purposes.
 *
 * <p>{@code orderDirection} is always {@code "BUY"} for investment plan executions.
 */
public record CreateOrderCommand(
        UUID orderId,
        UUID userId,
        String instrument,
        BigDecimal amount,
        String orderDirection
) {}
