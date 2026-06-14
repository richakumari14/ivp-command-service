package com.bux.ivp.event.handler;

import com.bux.ivp.config.KafkaTopics;
import com.bux.ivp.domain.service.OrderEventProcessor;
import com.bux.ivp.event.dto.OrderExecutedEvent;
import com.bux.ivp.event.dto.OrderFailedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes inbound order lifecycle events from {@code order-events} and delegates to
 * {@link OrderEventProcessor}.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventHandler {

    private final OrderEventProcessor orderEventProcessor;

    @KafkaListener(topics = KafkaTopics.ORDER_EVENTS)
    public void onOrderEvent(ConsumerRecord<String, Object> record) {
        Object payload = record.value();
        switch (payload) {
            case OrderExecutedEvent event -> handleOrderExecuted(event);
            case OrderFailedEvent event   -> handleOrderFailed(event);
            default -> log.warn("Unsupported order event type received: {}",
                    payload != null ? payload.getClass().getSimpleName() : "null");
        }
    }

    private void handleOrderExecuted(OrderExecutedEvent event) {
        log.info("Processing OrderExecuted: orderId={}", event.orderId());
        orderEventProcessor.handleOrderExecuted(event);
    }

    private void handleOrderFailed(OrderFailedEvent event) {
        log.info("Processing OrderFailed: orderId={}", event.orderId());
        orderEventProcessor.handleOrderFailed(event);
    }
}
