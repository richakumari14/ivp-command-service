package com.bux.ivp.command.publisher;

import com.bux.ivp.command.dto.CreateOrderCommand;
import com.bux.ivp.config.KafkaTopics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Publishes outbound order commands to the {@code order-commands} topic.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderCommandPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishCreateOrder(CreateOrderCommand command) {
        log.info("Publishing CreateOrder: orderId={}", command.orderId());
        try {
            kafkaTemplate.send(KafkaTopics.ORDER_COMMANDS, command.orderId().toString(), command)
                    .get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException(
                    "Failed to publish CreateOrder for orderId=" + command.orderId(), ex);
        }
    }
}
