package com.dropengine.api.reservation;

import com.dropengine.api.config.DropEngineProperties;
import com.dropengine.api.live.LiveEventBroker;
import com.dropengine.api.live.LiveEventMessage;
import com.dropengine.api.ops.MetricsRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
public class HoldCleanupJob {

    private static final Logger log = LoggerFactory.getLogger(HoldCleanupJob.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate txTemplate;
    private final LiveEventBroker liveEventBroker;
    private final MetricsRecorder metricsRecorder;
    private final DropEngineProperties properties;

    public HoldCleanupJob(
            NamedParameterJdbcTemplate jdbc,
            PlatformTransactionManager txManager,
            LiveEventBroker liveEventBroker,
            MetricsRecorder metricsRecorder,
            DropEngineProperties properties
    ) {
        this.jdbc = jdbc;
        this.txTemplate = new TransactionTemplate(txManager);
        this.liveEventBroker = liveEventBroker;
        this.metricsRecorder = metricsRecorder;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${dropengine.cleanup.interval-ms:2000}")
    public void scheduledCleanup() {
        if (!properties.cleanup().enabled()) {
            return;
        }
        cleanupExpiredHolds();
    }

    public int cleanupExpiredHolds() {
        List<ExpiredCandidate> candidates = findExpiredCandidates();
        int releasedCount = 0;
        for (ExpiredCandidate candidate : candidates) {
            if (releaseObservedHold(candidate.holdId(), candidate.eventId(), candidate.seatId(), candidate.buyerId())) {
                releasedCount++;
            }
        }
        return releasedCount;
    }

    public List<ExpiredCandidate> findExpiredCandidates() {
        return jdbc.query("""
                SELECT h.id AS hold_id, h.event_id, h.seat_id, h.buyer_id
                FROM holds h
                WHERE h.status = 'ACTIVE'
                  AND h.expires_at <= clock_timestamp()
                ORDER BY h.expires_at ASC
                LIMIT 50
                """,
                (rs, rowNum) -> new ExpiredCandidate(
                        UUID.fromString(rs.getString("hold_id")),
                        UUID.fromString(rs.getString("event_id")),
                        UUID.fromString(rs.getString("seat_id")),
                        UUID.fromString(rs.getString("buyer_id"))
                )
        );
    }

    /**
     * Releases ONLY the specific hold ID observed earlier, maintaining global lock order
     * (event_seats -> holds -> checkout_attempts). A delayed cleanup run will never
     * touch a newer hold that reclaimed the seat after expiry.
     */
    public boolean releaseObservedHold(UUID observedHoldId, UUID eventId, UUID seatId, UUID buyerId) {
        CleanupOutcome outcome = txTemplate.execute(status -> {
            List<ReleasedSeat> seatRows = jdbc.query("""
                    UPDATE event_seats
                    SET status = 'AVAILABLE',
                        active_hold_id = NULL,
                        held_by_buyer_id = NULL,
                        hold_expires_at = NULL,
                        version = version + 1,
                        updated_at = clock_timestamp()
                    WHERE id = :seatId
                      AND status = 'HELD'
                      AND active_hold_id = :observedHoldId
                      AND hold_expires_at <= clock_timestamp()
                    RETURNING seat_code, clock_timestamp() AS server_now
                    """,
                    new MapSqlParameterSource()
                            .addValue("seatId", seatId)
                            .addValue("observedHoldId", observedHoldId),
                    (rs, rowNum) -> new ReleasedSeat(
                            rs.getString("seat_code"),
                            rs.getTimestamp("server_now").toInstant()
                    )
            );

            int holdsUpdated = jdbc.update("""
                    UPDATE holds
                    SET status = 'EXPIRED',
                        released_at = clock_timestamp(),
                        release_reason = COALESCE(release_reason, 'TTL_EXPIRY_CLEANUP')
                    WHERE id = :observedHoldId
                      AND status = 'ACTIVE'
                      AND expires_at <= clock_timestamp()
                    """,
                    new MapSqlParameterSource("observedHoldId", observedHoldId)
            );

            List<UUID> expiredCheckouts = jdbc.query("""
                    UPDATE checkout_attempts
                    SET status = 'EXPIRED',
                        updated_at = clock_timestamp(),
                        completed_at = clock_timestamp()
                    WHERE hold_id = :observedHoldId
                      AND status = 'PENDING'
                    RETURNING id
                    """,
                    new MapSqlParameterSource("observedHoldId", observedHoldId),
                    (rs, rowNum) -> UUID.fromString(rs.getString("id"))
            );

            if (seatRows.isEmpty() && holdsUpdated == 0 && expiredCheckouts.isEmpty()) {
                return null;
            }

            String seatCode = seatRows.isEmpty() ? lookupSeatCode(seatId) : seatRows.getFirst().seatCode();
            Instant serverNow = seatRows.isEmpty() ? Instant.now() : seatRows.getFirst().serverNow();

            metricsRecorder.incrementHoldExpired();
            metricsRecorder.logActivity(
                    "HOLD_EXPIRED",
                    eventId,
                    seatId,
                    seatCode,
                    buyerId,
                    observedHoldId,
                    expiredCheckouts.isEmpty() ? null : expiredCheckouts.getFirst(),
                    "Hold expired on seat " + seatCode,
                    null
            );

            return new CleanupOutcome(
                    !seatRows.isEmpty(),
                    seatCode,
                    expiredCheckouts,
                    serverNow
            );
        });

        if (outcome == null) {
            return false;
        }

        if (outcome.seatReleased()) {
            liveEventBroker.notifyAllInstances(LiveEventMessage.seatChanged(
                    "HOLD_EXPIRED",
                    eventId,
                    seatId,
                    outcome.seatCode(),
                    "AVAILABLE",
                    null,
                    null,
                    null,
                    "Hold expired on seat " + outcome.seatCode(),
                    properties.replicaId(),
                    outcome.serverNow()
            ));
        }

        for (UUID checkoutId : outcome.expiredCheckoutIds()) {
            liveEventBroker.notifyAllInstances(LiveEventMessage.checkoutUpdated(
                    "CHECKOUT_EXPIRED",
                    eventId,
                    seatId,
                    outcome.seatCode(),
                    outcome.seatReleased() ? "AVAILABLE" : null,
                    null,
                    null,
                    null,
                    checkoutId,
                    "EXPIRED",
                    null,
                    "Checkout expired on seat " + outcome.seatCode() + " after hold deadline",
                    properties.replicaId(),
                    outcome.serverNow()
            ));
        }
        log.debug("Released observed expired hold {} on seat {}", observedHoldId, outcome.seatCode());
        return true;
    }

    private String lookupSeatCode(UUID seatId) {
        List<String> codes = jdbc.query(
                "SELECT seat_code FROM event_seats WHERE id = :seatId",
                new MapSqlParameterSource("seatId", seatId),
                (rs, rowNum) -> rs.getString("seat_code")
        );
        return codes.isEmpty() ? "" : codes.getFirst();
    }

    public record ExpiredCandidate(UUID holdId, UUID eventId, UUID seatId, UUID buyerId) {}

    private record ReleasedSeat(String seatCode, Instant serverNow) {}

    private record CleanupOutcome(
            boolean seatReleased,
            String seatCode,
            List<UUID> expiredCheckoutIds,
            Instant serverNow
    ) {}
}
