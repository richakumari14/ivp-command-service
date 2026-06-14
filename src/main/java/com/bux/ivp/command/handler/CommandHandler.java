package com.bux.ivp.command.handler;

import com.bux.ivp.command.dto.CreatePlanCommand;
import com.bux.ivp.command.dto.DeletePlanCommand;
import com.bux.ivp.command.dto.ExecutePlanCommand;
import com.bux.ivp.config.KafkaTopics;
import com.bux.ivp.domain.service.CreatePlanUseCase;
import com.bux.ivp.domain.service.DeletePlanUseCase;
import com.bux.ivp.domain.service.ExecutePlanUseCase;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes inbound commands from {@code ivp-commands} and delegates to the appropriate use case.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CommandHandler {

    private final CreatePlanUseCase createPlanUseCase;
    private final DeletePlanUseCase deletePlanUseCase;
    private final ExecutePlanUseCase executePlanUseCase;

    @KafkaListener(topics = KafkaTopics.IVP_COMMANDS)
    public void onCommand(ConsumerRecord<String, Object> record) {
        Object payload = record.value();
        switch (payload) {
            case CreatePlanCommand command -> handleCreatePlan(command);
            case DeletePlanCommand command -> handleDeletePlan(command);
            case ExecutePlanCommand command -> handleExecutePlan(command);
            default -> log.warn("Unsupported command type received: {}",
                    payload != null ? payload.getClass().getSimpleName() : "null");
        }
    }

    private void handleCreatePlan(CreatePlanCommand command) {
        log.info("Processing CreatePlan: commandId={}", command.commandId());
        createPlanUseCase.execute(command);
    }

    private void handleDeletePlan(DeletePlanCommand command) {
        log.info("Processing DeletePlan: planId={}", command.planId());
        deletePlanUseCase.execute(command);
    }

    private void handleExecutePlan(ExecutePlanCommand command) {
        log.info("Processing ExecutePlan: planId={}", command.planId());
        executePlanUseCase.execute(command);
    }
}
