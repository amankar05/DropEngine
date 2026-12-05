package com.dropengine.worker.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class PaymentRequestConsumer {

    private final WorkerControlService controlService;
    private final PaymentProcessorService processorService;
    private final WorkerOutboxRelay outboxRelay;
    private final ObjectMapper objectMapper;

    public PaymentRequestConsumer(
            WorkerControlService controlService,
            PaymentProcessorService processorService,
            WorkerOutboxRelay outboxRelay,
            ObjectMapper objectMapper
    ) {
        this.controlService = controlService;
        this.processorService = processorService;
        this.outboxRelay = outboxRelay;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            id = WorkerControlService.LISTENER_ID,
            topics = "${dropengine.topics.payment-requests}",
            groupId = "dropengine-worker",
            containerFactory = "workerKafkaListenerContainerFactory"
    )
    public void onPaymentRequest(String payload, Acknowledgment acknowledgment) throws InterruptedException {
        if (controlService.isPaused()) {
            controlService.ensureContainerPaused();
            acknowledgment.nack(Duration.ofMillis(500));
            return;
        }

        WorkerPaymentEvents.PaymentRequestedEvent event = parse(payload);

        int delayMs = controlService.getSimulatedDelayMs();
        if (delayMs > 0) {
            Thread.sleep(delayMs);
        }

        // Re-check pause right before committing payment execution
        if (controlService.isPaused()) {
            controlService.ensureContainerPaused();
            acknowledgment.nack(Duration.ofMillis(500));
            return;
        }

        // Persists payment_executions + worker_outbox_events in a single DB transaction
        processorService.processPaymentRequest(event);

        // Acknowledge Kafka ONLY after PostgreSQL transaction has committed
        acknowledgment.acknowledge();

        // Trigger immediate outbox publish pass (if outbox relay is enabled and unpaused)
        outboxRelay.triggerPublishPass();
    }

    private WorkerPaymentEvents.PaymentRequestedEvent parse(String payload) {
        try {
            return objectMapper.readValue(payload, WorkerPaymentEvents.PaymentRequestedEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed PaymentRequestedEvent payload", e);
        }
    }
}
