package com.bux.ivp.event.publisher;

import com.bux.ivp.config.KafkaTopics;
import com.bux.ivp.event.dto.PlanCreatedEvent;
import com.bux.ivp.event.dto.PlanDeletedEvent;
import com.bux.ivp.event.dto.PlanExecutionCompletedEvent;
import com.bux.ivp.event.dto.PlanOrderFilledEvent;
import com.bux.ivp.event.dto.PlanOrderRejectedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Publishes IVP domain events to the {@code ivp-events} topic.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IvpEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishPlanCreated(PlanCreatedEvent event) {
        publish(KafkaTopics.IVP_EVENTS, event.planId().toString(), event, "PlanCreated");
    }

    public void publishPlanDeleted(PlanDeletedEvent event) {
        publish(KafkaTopics.IVP_EVENTS, event.planId().toString(), event, "PlanDeleted");
    }

    public void publishPlanOrderFilled(PlanOrderFilledEvent event) {
        publish(KafkaTopics.IVP_EVENTS, event.planId().toString(), event, "PlanOrderFilled");
    }

    public void publishPlanOrderRejected(PlanOrderRejectedEvent event) {
        publish(KafkaTopics.IVP_EVENTS, event.planId().toString(), event, "PlanOrderRejected");
    }

    public void publishPlanExecutionCompleted(PlanExecutionCompletedEvent event) {
        publish(KafkaTopics.IVP_EVENTS, event.planId().toString(), event, "PlanExecutionCompleted");
    }

    private void publish(String topic, String key, Object event, String eventType) {
        log.info("Publishing {}: planId={}", eventType, key);
        try {
            kafkaTemplate.send(topic, key, event).get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to publish " + eventType + " for planId=" + key, ex);
        }
    }
}
