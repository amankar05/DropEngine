package com.dropengine.api.ops;

import com.dropengine.api.config.DropEngineProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.UUID;

@Component
public class MetricsRecorder {

    private final NamedParameterJdbcTemplate jdbc;
    private final DropEngineProperties properties;

    private final Counter holdAttemptsCounter;
    private final Counter holdSucceededCounter;
    private final Counter holdConflictCounter;
    private final Counter holdExpiredCounter;
    private final Counter checkoutStartedCounter;
    private final Counter bookingConfirmedCounter;
    private final Counter paymentFailedCounter;
    private final Counter paymentReversedCounter;
    private final Counter paymentDeduplicatedCounter;
    private final Timer holdRequestTimer;
    private final Timer holdDbUpdateTimer;

    public MetricsRecorder(
            NamedParameterJdbcTemplate jdbc,
            DropEngineProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.jdbc = jdbc;
        this.properties = properties;

        this.holdAttemptsCounter = Counter.builder("dropengine.holds.attempts")
                .description("Total hold attempt requests")
                .register(meterRegistry);
        this.holdSucceededCounter = Counter.builder("dropengine.holds.succeeded")
                .description("Total successful hold acquisitions")
                .register(meterRegistry);
        this.holdConflictCounter = Counter.builder("dropengine.holds.conflicts")
                .description("Total rejected hold requests due to booking conflicts")
                .register(meterRegistry);
        this.holdExpiredCounter = Counter.builder("dropengine.holds.expired")
                .description("Total expired holds")
                .register(meterRegistry);
        this.checkoutStartedCounter = Counter.builder("dropengine.checkouts.started")
                .description("Total checkout attempts initiated")
                .register(meterRegistry);
        this.bookingConfirmedCounter = Counter.builder("dropengine.bookings.confirmed")
                .description("Total confirmed bookings")
                .register(meterRegistry);
        this.paymentFailedCounter = Counter.builder("dropengine.payments.failed")
                .description("Total failed payment attempts")
                .register(meterRegistry);
        this.paymentReversedCounter = Counter.builder("dropengine.payments.reversed")
                .description("Total simulated reversals after expiry or reassignment")
                .register(meterRegistry);
        this.paymentDeduplicatedCounter = Counter.builder("dropengine.payments.deduplicated")
                .description("Total duplicate payment result events ignored")
                .register(meterRegistry);
        this.holdRequestTimer = Timer.builder("dropengine.hold.request.latency")
                .description("End-to-end hold request latency")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);
        this.holdDbUpdateTimer = Timer.builder("dropengine.hold.db.update.latency")
                .description("Conditional PostgreSQL UPDATE event_seats duration")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);
    }

    public void recordHoldAttemptMetric(String outcome, double totalLatencyMs, Double dbUpdateMs) {
        holdAttemptsCounter.increment();
        holdRequestTimer.record(Duration.ofNanos((long) (totalLatencyMs * 1_000_000.0)));
        if (dbUpdateMs != null) {
            holdDbUpdateTimer.record(Duration.ofNanos((long) (dbUpdateMs * 1_000_000.0)));
        }
        if ("SUCCEEDED".equals(outcome)) {
            holdSucceededCounter.increment();
        } else if ("CONFLICT".equals(outcome)) {
            holdConflictCounter.increment();
        }
        jdbc.update("""
                INSERT INTO request_metrics (operation, outcome, latency_ms, db_update_ms, replica_id, created_at)
                VALUES ('CREATE_HOLD', :outcome, :latencyMs, :dbUpdateMs, :replicaId, clock_timestamp())
                """,
                new MapSqlParameterSource()
                        .addValue("outcome", outcome)
                        .addValue("latencyMs", totalLatencyMs)
                        .addValue("dbUpdateMs", dbUpdateMs)
                        .addValue("replicaId", properties.replicaId())
        );
    }

    public void incrementHoldExpired() {
        holdExpiredCounter.increment();
    }

    public void incrementCheckoutStarted() {
        checkoutStartedCounter.increment();
    }

    public void incrementBookingConfirmed() {
        bookingConfirmedCounter.increment();
    }

    public void incrementPaymentFailed() {
        paymentFailedCounter.increment();
    }

    public void incrementPaymentReversed() {
        paymentReversedCounter.increment();
    }

    public void incrementPaymentDeduplicated() {
        paymentDeduplicatedCounter.increment();
    }

    public void logActivity(
            String activityType,
            UUID eventId,
            UUID seatId,
            String seatCode,
            UUID buyerId,
            UUID holdId,
            UUID checkoutAttemptId,
            String message,
            String metadata
    ) {
        jdbc.update("""
                INSERT INTO domain_activity (
                    activity_type, event_id, seat_id, seat_code, buyer_id, hold_id,
                    checkout_attempt_id, replica_id, message, metadata, created_at
                ) VALUES (
                    :activityType, :eventId, :seatId, :seatCode, :buyerId, :holdId,
                    :checkoutAttemptId, :replicaId, :message, :metadata, clock_timestamp()
                )
                """,
                new MapSqlParameterSource()
                        .addValue("activityType", activityType)
                        .addValue("eventId", eventId)
                        .addValue("seatId", seatId)
                        .addValue("seatCode", seatCode)
                        .addValue("buyerId", buyerId)
                        .addValue("holdId", holdId)
                        .addValue("checkoutAttemptId", checkoutAttemptId)
                        .addValue("replicaId", properties.replicaId())
                        .addValue("message", message)
                        .addValue("metadata", metadata)
        );
    }
}
