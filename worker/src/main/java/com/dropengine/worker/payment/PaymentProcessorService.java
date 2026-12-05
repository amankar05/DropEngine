package com.dropengine.worker.payment;

import com.dropengine.worker.config.WorkerProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class PaymentProcessorService {

    private final NamedParameterJdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final WorkerProperties properties;

    private final Counter processedCounter;
    private final Counter deduplicatedCounter;
    private final Counter failedCounter;

    public PaymentProcessorService(
            NamedParameterJdbcTemplate jdbc,
            ObjectMapper objectMapper,
            WorkerProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.processedCounter = Counter.builder("dropengine.worker.payments.processed")
                .description("Payments executed and persisted with result outbox")
                .register(meterRegistry);
        this.deduplicatedCounter = Counter.builder("dropengine.worker.payments.deduplicated")
                .description("Duplicate PaymentRequested messages ignored by checkoutAttemptId")
                .register(meterRegistry);
        this.failedCounter = Counter.builder("dropengine.worker.payments.failed")
                .description("Simulated payment declines")
                .register(meterRegistry);
    }

    @Transactional
    public ProcessingOutcome processPaymentRequest(WorkerPaymentEvents.PaymentRequestedEvent event) {
        if ("FAIL_TRANSIENT".equalsIgnoreCase(event.paymentMode())) {
            throw new IllegalStateException("Simulated transient worker failure for retry/DLQ testing");
        }

        UUID executionId = UUID.randomUUID();
        UUID resultEventId = UUID.randomUUID();
        boolean shouldFail = "FAIL".equalsIgnoreCase(event.paymentMode());
        String status = shouldFail ? "FAILED" : "SUCCEEDED";
        String paymentReference = "PAY-" + executionId.toString().substring(0, 8).toUpperCase();
        String failureReason = shouldFail ? "Simulated card decline" : null;

        // Deduplicate payment requests by stable checkout_attempt_id inside the DB transaction
        List<UUID> inserted = jdbc.query("""
                INSERT INTO worker.payment_executions (
                    id, checkout_attempt_id, request_event_id, hold_id, event_id, seat_id,
                    buyer_id, amount_cents, status, payment_reference, failure_reason,
                    result_event_id, created_at
                ) VALUES (
                    :id, :attemptId, :reqEventId, :holdId, :eventId, :seatId,
                    :buyerId, :amountCents, :status, :paymentRef, :failureReason,
                    :resultEventId, clock_timestamp()
                )
                ON CONFLICT (checkout_attempt_id) DO NOTHING
                RETURNING id
                """,
                new MapSqlParameterSource()
                        .addValue("id", executionId)
                        .addValue("attemptId", event.checkoutAttemptId())
                        .addValue("reqEventId", event.eventId())
                        .addValue("holdId", event.holdId())
                        .addValue("eventId", event.eventIdRef())
                        .addValue("seatId", event.seatId())
                        .addValue("buyerId", event.buyerId())
                        .addValue("amountCents", event.amountCents())
                        .addValue("status", status)
                        .addValue("paymentRef", paymentReference)
                        .addValue("failureReason", failureReason)
                        .addValue("resultEventId", resultEventId),
                (rs, rowNum) -> UUID.fromString(rs.getString("id"))
        );

        if (inserted.isEmpty()) {
            deduplicatedCounter.increment();
            return new ProcessingOutcome(false, null);
        }

        WorkerPaymentEvents.PaymentResultEvent resultEvent = new WorkerPaymentEvents.PaymentResultEvent(
                resultEventId,
                event.checkoutAttemptId(),
                event.holdId(),
                event.eventIdRef(),
                event.seatId(),
                event.buyerId(),
                event.amountCents(),
                status,
                paymentReference,
                failureReason,
                Instant.now()
        );
        String payloadJson = serialize(resultEvent);

        // Persist result outbox event in the exact same DB transaction
        jdbc.update("""
                INSERT INTO worker.worker_outbox_events (
                    id, aggregate_type, aggregate_id, event_type, topic, partition_key,
                    payload, status, attempts, max_attempts, next_retry_at, created_at
                ) VALUES (
                    :id, 'PAYMENT_EXECUTION', :aggregateId, 'PaymentResult', :topic, :partitionKey,
                    :payload, 'PENDING', 0, :maxAttempts, clock_timestamp(), clock_timestamp()
                )
                """,
                new MapSqlParameterSource()
                        .addValue("id", resultEventId)
                        .addValue("aggregateId", event.checkoutAttemptId())
                        .addValue("topic", properties.topics().paymentResults())
                        .addValue("partitionKey", event.checkoutAttemptId().toString())
                        .addValue("payload", payloadJson)
                        .addValue("maxAttempts", properties.worker().outboxMaxAttempts())
        );

        processedCounter.increment();
        if (shouldFail) {
            failedCounter.increment();
        }
        return new ProcessingOutcome(true, resultEventId);
    }

    private String serialize(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize PaymentResultEvent", e);
        }
    }

    public record ProcessingOutcome(boolean newlyProcessed, UUID resultEventId) {}
}
