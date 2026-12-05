package com.dropengine.api.outbox;

import com.dropengine.api.config.DropEngineProperties;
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
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate txTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final DropEngineProperties properties;

    public OutboxRelay(
            NamedParameterJdbcTemplate jdbc,
            PlatformTransactionManager txManager,
            KafkaTemplate<String, String> kafkaTemplate,
            DropEngineProperties properties
    ) {
        this.jdbc = jdbc;
        this.txTemplate = new TransactionTemplate(txManager);
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${dropengine.outbox.poll-interval-ms:200}")
    public void scheduledRelay() {
        if (!properties.outbox().enabled()) {
            return;
        }
        publishPendingBatch();
    }

    public void triggerPublishPass() {
        if (!properties.outbox().enabled()) {
            return;
        }
        publishPendingBatch();
    }

    public int publishPendingBatch() {
        List<OutboxRow> claimed = claimBatch();
        int publishedCount = 0;
        for (OutboxRow row : claimed) {
            try {
                kafkaTemplate.send(row.topic(), row.partitionKey(), row.payload())
                        .get(5, TimeUnit.SECONDS);
                markPublished(row.id());
                publishedCount++;
            } catch (Exception ex) {
                log.warn("Outbox relay publish failed for event {} (attempt {}): {}",
                        row.id(), row.attempts() + 1, ex.getMessage());
                markRetryOrFailed(row, ex.getMessage());
            }
        }
        return publishedCount;
    }

    private List<OutboxRow> claimBatch() {
        return txTemplate.execute(status -> jdbc.query("""
                WITH claimed AS (
                    SELECT id
                    FROM outbox_events
                    WHERE (
                        (status = 'PENDING' AND next_retry_at <= clock_timestamp())
                        OR (status = 'PROCESSING' AND locked_at <= clock_timestamp() - (:lockTimeoutSeconds * INTERVAL '1 second'))
                    )
                    ORDER BY created_at ASC
                    LIMIT :batchSize
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_events o
                SET status = 'PROCESSING',
                    locked_by = :replicaId,
                    locked_at = clock_timestamp()
                FROM claimed
                WHERE o.id = claimed.id
                RETURNING o.id, o.event_type, o.topic, o.partition_key, o.payload, o.attempts, o.max_attempts
                """,
                new MapSqlParameterSource()
                        .addValue("lockTimeoutSeconds", properties.outbox().lockTimeoutSeconds())
                        .addValue("batchSize", properties.outbox().batchSize())
                        .addValue("replicaId", properties.replicaId()),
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
                UPDATE outbox_events
                SET status = 'PUBLISHED',
                    published_at = clock_timestamp(),
                    locked_by = NULL,
                    locked_at = NULL
                WHERE id = :id
                  AND locked_by = :replicaId
                """,
                new MapSqlParameterSource()
                        .addValue("id", id)
                        .addValue("replicaId", properties.replicaId())
        );
    }

    private void markRetryOrFailed(OutboxRow row, String error) {
        int nextAttempt = row.attempts() + 1;
        boolean exhausted = nextAttempt >= row.maxAttempts();
        long backoffMs = Math.min(30_000L, (1L << Math.min(nextAttempt, 6)) * 250L);
        String truncatedError = error == null ? "Kafka publish error" : error.substring(0, Math.min(error.length(), 1000));

        txTemplate.executeWithoutResult(status -> {
            jdbc.update("""
                    UPDATE outbox_events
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
                            .addValue("error", truncatedError)
            );
            if (exhausted) {
                jdbc.update("""
                        INSERT INTO failed_events (
                            id, event_id, topic, partition_key, event_type, payload,
                            attempts, error_message, status, first_failed_at, last_failed_at
                        ) VALUES (
                            :id, :eventId, :topic, :partitionKey, :eventType, :payload,
                            :attempts, :error, 'DEAD_LETTER', clock_timestamp(), clock_timestamp()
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
                                .addValue("error", truncatedError)
                );
            }
        });
    }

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
