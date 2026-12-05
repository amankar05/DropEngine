package com.dropengine.worker.control;

import com.dropengine.worker.config.WorkerProperties;
import com.dropengine.worker.payment.WorkerControlService;
import com.dropengine.worker.payment.WorkerOutboxRelay;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/internal")
public class WorkerControlController {

    private final WorkerControlService controlService;
    private final WorkerOutboxRelay outboxRelay;
    private final NamedParameterJdbcTemplate jdbc;
    private final MeterRegistry meterRegistry;
    private final WorkerProperties properties;

    public WorkerControlController(
            WorkerControlService controlService,
            WorkerOutboxRelay outboxRelay,
            NamedParameterJdbcTemplate jdbc,
            MeterRegistry meterRegistry,
            WorkerProperties properties
    ) {
        this.controlService = controlService;
        this.outboxRelay = outboxRelay;
        this.jdbc = jdbc;
        this.meterRegistry = meterRegistry;
        this.properties = properties;
    }

    @GetMapping("/status")
    public WorkerStatusResponse getStatus() {
        boolean paused = controlService.isPaused();
        boolean outboxPaused = controlService.isOutboxRelayPaused();
        int unpublishedOutbox = controlService.countUnpublishedOutbox();

        Integer processedPayments = jdbc.queryForObject(
                "SELECT COUNT(*) FROM worker.payment_executions",
                new MapSqlParameterSource(),
                Integer.class
        );
        List<String> lastIds = jdbc.query("""
                SELECT id::text
                FROM worker.worker_outbox_events
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (rs, rowNum) -> rs.getString(1)
        );
        Integer failedCount = jdbc.queryForObject(
                "SELECT COUNT(*) FROM worker.failed_events WHERE status = 'DEAD_LETTER'",
                new MapSqlParameterSource(),
                Integer.class
        );

        return new WorkerStatusResponse(
                properties.worker().instanceId(),
                paused,
                outboxPaused,
                unpublishedOutbox,
                processedPayments == null ? 0 : processedPayments,
                (long) getCounter("dropengine.worker.payments.deduplicated"),
                (long) getCounter("dropengine.worker.payments.replayed"),
                failedCount == null ? 0 : failedCount,
                lastIds.isEmpty() ? null : UUID.fromString(lastIds.getFirst())
        );
    }

    @GetMapping("/failed-events")
    public List<WorkerFailedEvent> getFailedEvents() {
        return jdbc.query("""
                SELECT id, event_id, checkout_attempt_id, topic, event_type, attempts, error_message, status, last_failed_at
                FROM worker.failed_events
                ORDER BY last_failed_at DESC
                LIMIT 25
                """,
                (rs, rowNum) -> new WorkerFailedEvent(
                        UUID.fromString(rs.getString("id")),
                        rs.getString("event_id") == null ? null : UUID.fromString(rs.getString("event_id")),
                        rs.getString("checkout_attempt_id") == null ? null : UUID.fromString(rs.getString("checkout_attempt_id")),
                        rs.getString("topic"),
                        rs.getString("event_type"),
                        rs.getInt("attempts"),
                        rs.getString("error_message"),
                        rs.getString("status"),
                        rs.getTimestamp("last_failed_at").toInstant()
                )
        );
    }

    @PostMapping("/control/pause")
    public PauseStateResponse pause() {
        requireDemoEnabled();
        controlService.pause();
        return new PauseStateResponse(true);
    }

    @PostMapping("/control/resume")
    public PauseStateResponse resume() {
        requireDemoEnabled();
        controlService.resume();
        outboxRelay.triggerPublishPass();
        return new PauseStateResponse(false);
    }

    @PostMapping("/demo/replay-last-payment")
    public WorkerOutboxRelay.ReplayResult replayLastPayment() {
        requireDemoEnabled();
        return outboxRelay.replayLastPaymentResult();
    }

    private void requireDemoEnabled() {
        if (!properties.worker().demoEnabled()) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Worker demo controls are only enabled under demo profile");
        }
    }

    private double getCounter(String name) {
        Counter counter = meterRegistry.find(name).counter();
        return counter == null ? 0.0 : counter.count();
    }

    public record PauseStateResponse(boolean paused) {}

    public record WorkerStatusResponse(
            String instanceId,
            boolean paused,
            boolean outboxRelayPaused,
            int unpublishedOutboxCount,
            int processedPayments,
            long deduplicatedRequests,
            long replayedResults,
            int failedEventCount,
            UUID lastResultEventId
    ) {}

    public record WorkerFailedEvent(
            UUID id,
            UUID eventId,
            UUID checkoutAttemptId,
            String topic,
            String eventType,
            int attempts,
            String errorMessage,
            String status,
            Instant lastFailedAt
    ) {}
}
