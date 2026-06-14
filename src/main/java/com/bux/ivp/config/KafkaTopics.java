package com.bux.ivp.config;

/**
 * Centralised Kafka topic name constants.
 * Always reference these instead of hard-coding string literals.
 */
public final class KafkaTopics {

    private KafkaTopics() {}

    /** Inbound: commands directed at the IVP service (CreatePlan, DeletePlan, ExecutePlan). */
    public static final String IVP_COMMANDS = "ivp-commands";

    /** Inbound: order lifecycle events produced by the Order Domain (OrderExecuted, OrderFailed). */
    public static final String ORDER_EVENTS = "order-events";

    /** Outbound: order commands sent to the Order Domain (CreateOrder). */
    public static final String ORDER_COMMANDS = "order-commands";

    /** Outbound: IVP domain events (PlanCreated, PlanDeleted, PlanOrderFilled, …). */
    public static final String IVP_EVENTS = "ivp-events";
}
