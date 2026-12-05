package com.dropengine.worker.payment;

import com.dropengine.worker.config.WorkerProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class WorkerOutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(WorkerOutboxRelay.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate txTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final WorkerControlService controlService;
    private final WorkerProperties properties;
    private final Counter replayedCounter;

    public WorkerOutboxRelay(
            NamedParameterJdbcTemplate jdbc,
            PlatformTransactionManager txManager,
            KafkaTemplate<String, String> kafkaTemplate,
            WorkerControlService controlService,
            WorkerProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.jdbc = jdbc;
        this.txTemplate = new TransactionTemplate(txManager);
        this.kafkaTemplate = kafkaTemplate;
        this.controlService = controlService;
        this.properties = properties;
        this.replayedCounter = Counter.builder("dropengine.worker.payments.replayed")
                .description("Manual payment result replays using the same event ID")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${dropengine.worker.outbox-poll-interval-ms:200}")
    public void scheduledRelay() {
        if (!properties.worker().outboxEnabled() || controlService.isOutboxRelayPaused()) {
            return;
        }
        publishPendingBatch();
    }

    public void triggerPublishPass() {
        if (!properties.worker().outboxEnabled() || controlService.isOutboxRelayPaused()) {
            return;
        }
        publishPendingBatch();
    }

    public int publishPendingBatch() {
        List<OutboxRow> claimed = claimBatch();
        int count = 0;
        for (OutboxRow row : claimed) {
            try {
                kafkaTemplate.send(row.topic(), row.partitionKey(), row.payload())
                        .get(5, TimeUnit.SECONDS);
                markPublished(row.id());
                count++;
            } catch (Exception ex) {
                log.warn("Worker outbox publish failed for event {}: {}", row.id(), ex.getMessage());
                markRetryOrFailed(row, ex.getMessage());
            }
        }
        return count;
    }

    public ReplayResult replayLastPaymentResult() {
        List<OutboxRow> rows = jdbc.query("""
                SELECT id, event_type, topic, partition_key, payload, attempts, max_attempts
                FROM worker.worker_outbox_events
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (rs, rowNum) -> new OutboxRow(
                        UUID.fromString(rs.getString("id")),
                        rs.getString("event_type"),
                        rs.getString("topic"),
                        rs.getString("partition_key"),
                        rs.getString("payload"),
                        rs.getInt("attempts"),
                        rs.getInt("max_attempts")
                )
        );
        if (rows.isEmpty()) {
            return new ReplayResult(false, null, "No payment result events exist to replay yet");
        }
        OutboxRow last = rows.getFirst();
        try {
            kafkaTemplate.send(last.topic(), last.partitionKey(), last.payload())
                    .get(5, TimeUnit.SECONDS);
            replayedCounter.increment();
            return new ReplayResult(
                    true,
                    last.id(),
                    "Replayed PaymentResult event " + last.id() + " to " + last.topic()
            );
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to replay payment result event " + last.id(), ex);
        }
    }

    private List<OutboxRow> claimBatch() {
        return txTemplate.execute(status -> jdbc.query("""
                WITH claimed AS (
                    SELECT id
                    FROM worker.worker_outbox_events
                    WHERE (
                        (status = 'PENDING' AND next_retry_at <= clock_timestamp())
                        OR (status = 'PROCESSING' AND locked_at <= clock_timestamp() - (:lockTimeout * INTERVAL '1 second'))
                    )
                    ORDER BY created_at ASC
                    LIMIT :batchSize
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE worker.worker_outbox_events o
                SET status = 'PROCESSING',
                    locked_by = :instanceId,
                    locked_at = clock_timestamp()
                FROM claimed
                WHERE o.id = claimed.id
                RETURNING o.id, o.event_type, o.topic, o.partition_key, o.payload, o.attempts, o.max_attempts
                """,
                new MapSqlParameterSource()
                        .addValue("lockTimeout", properties.worker().outboxLockTimeoutSeconds())
                        .addValue("batchSize", properties.worker().outboxBatchSize())
                        .addValue("instanceId", properties.worker().instanceId()),
                (rs, rowNum) -> new OutboxRow(
                        UUID.fromString(rs.getString("id")),
                        rs.getString("event_type"),
                        rs.getString("topic"),
                        rs.getString("partition_key"),
                        rs.getString("payload"),
                        rs.getInt("attempts"),
                        rs.getInt("max_attempts")
                )
        ));
    }

    private void markPublished(UUID id) {
        jdbc.update("""
                UPDATE worker.worker_outbox_events
                SET status = 'PUBLISHED',
                    published_at = clock_timestamp(),
                    locked_by = NULL,
                    locked_at = NULL
                WHERE id = :id
                  AND locked_by = :instanceId
                """,
                new MapSqlParameterSource()
                        .addValue("id", id)
                        .addValue("instanceId", properties.worker().instanceId())
        );
    }

    private void markRetryOrFailed(OutboxRow row, String error) {
        int nextAttempt = row.attempts() + 1;
        boolean exhausted = nextAttempt >= row.maxAttempts();
        long backoffMs = Math.min(30_000L, (1L << Math.min(nextAttempt, 6)) * 250L);
        String truncated = error == null ? "Kafka publish error" : error.substring(0, Math.min(error.length(), 1000));

        txTemplate.executeWithoutResult(status -> {
            jdbc.update("""
                    UPDATE worker.worker_outbox_events
                    SET status = :status,
                        attempts = :attempts,
                        next_retry_at = clock_timestamp() + (:backoffMs * INTERVAL '1 millisecond'),
                        locked_by = NULL,
                        locked_at = NULL,
                        last_error = :error
                    WHERE id = :id
                    """,
                    new MapSqlParameterSource()
                            .addValue("id", row.id())
                            .addValue("status", exhausted ? "FAILED" : "PENDING")
                            .addValue("attempts", nextAttempt)
                            .addValue("backoffMs", backoffMs)
                            .addValue("error", truncated)
            );
            if (exhausted) {
                jdbc.update("""
                        INSERT INTO worker.failed_events (
                            id, event_id, checkout_attempt_id, topic, partition_key, event_type,
                            payload, attempts, error_message, status, first_failed_at, last_failed_at
                        ) VALUES (
                            :id, :eventId, NULL, :topic, :partitionKey, :eventType,
                            :payload, :attempts, :error, 'DEAD_LETTER', clock_timestamp(), clock_timestamp()
                        )
                        """,
                        new MapSqlParameterSource()
                                .addValue("id", UUID.randomUUID())
                                .addValue("eventId", row.id())
                                .addValue("topic", row.topic())
                                .addValue("partitionKey", row.partitionKey())
                                .addValue("eventType", row.eventType())
                                .addValue("payload", row.payload())
                                .addValue("attempts", nextAttempt)
                                .addValue("error", truncated)
                );
            }
        });
    }

    public record ReplayResult(boolean replayed, UUID eventId, String message) {}

    private record OutboxRow(
            UUID id,
            String eventType,
            String topic,
            String partitionKey,
            String payload,
            int attempts,
            int maxAttempts
    ) {}
}
