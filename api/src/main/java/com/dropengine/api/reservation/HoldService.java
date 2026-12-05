package com.dropengine.api.reservation;

import com.dropengine.api.common.ConflictException;
import com.dropengine.api.common.ForbiddenException;
import com.dropengine.api.common.HashUtils;
import com.dropengine.api.common.NotFoundException;
import com.dropengine.api.config.DropEngineProperties;
import com.dropengine.api.idempotency.IdempotencyService;
import com.dropengine.api.live.LiveEventBroker;
import com.dropengine.api.live.LiveEventMessage;
import com.dropengine.api.ops.MetricsRecorder;
import com.dropengine.api.session.BuyerSession;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class HoldService {

    private static final String OP_CREATE_HOLD = "CREATE_HOLD";

    private final NamedParameterJdbcTemplate jdbc;
    private final IdempotencyService idempotencyService;
    private final LiveEventBroker liveEventBroker;
    private final MetricsRecorder metricsRecorder;
    private final DropEngineProperties properties;

    public HoldService(
            NamedParameterJdbcTemplate jdbc,
            IdempotencyService idempotencyService,
            LiveEventBroker liveEventBroker,
            MetricsRecorder metricsRecorder,
            DropEngineProperties properties
    ) {
        this.jdbc = jdbc;
        this.idempotencyService = idempotencyService;
        this.liveEventBroker = liveEventBroker;
        this.metricsRecorder = metricsRecorder;
        this.properties = properties;
    }

    public IdempotencyService.ExecutionResult<HoldDtos.HoldResponse> createHold(
            UUID eventId,
            UUID seatId,
            BuyerSession buyer,
            String idempotencyKey
    ) {
        long requestStartNs = System.nanoTime();
        String requestHash = HashUtils.sha256Hex(OP_CREATE_HOLD + ":" + eventId + ":" + seatId);
        AtomicReference<Double> dbUpdateMsRef = new AtomicReference<>();
        AtomicReference<String> outcomeRef = new AtomicReference<>("ERROR");

        try {
            IdempotencyService.ExecutionResult<HoldDtos.HoldResponse> result = idempotencyService.execute(
                    buyer.buyerId(),
                    OP_CREATE_HOLD,
                    idempotencyKey,
                    requestHash,
                    HoldDtos.HoldResponse.class,
                    () -> attemptAcquireSeatHold(eventId, seatId, buyer, dbUpdateMsRef, outcomeRef)
            );

            if (!result.replayed()) {
                double totalMs = (System.nanoTime() - requestStartNs) / 1_000_000.0;
                String outcome = result.httpStatus() == HttpStatus.CREATED.value()
                        ? "SUCCEEDED"
                        : (result.httpStatus() == HttpStatus.CONFLICT.value() ? "CONFLICT" : "ERROR");
                metricsRecorder.recordHoldAttemptMetric(outcome, totalMs, dbUpdateMsRef.get());
            }
            return result;
        } catch (ConflictException ex) {
            double totalMs = (System.nanoTime() - requestStartNs) / 1_000_000.0;
            metricsRecorder.recordHoldAttemptMetric("CONFLICT", totalMs, dbUpdateMsRef.get());
            throw ex;
        }
    }

    private IdempotencyService.Outcome<HoldDtos.HoldResponse> attemptAcquireSeatHold(
            UUID eventId,
            UUID seatId,
            BuyerSession buyer,
            AtomicReference<Double> dbUpdateMsRef,
            AtomicReference<String> outcomeRef
    ) {
        UUID newHoldId = UUID.randomUUID();
        long dbStartNs = System.nanoTime();
        List<SeatUpdateRow> updated = jdbc.query("""
                UPDATE event_seats
                SET status = 'HELD',
                    active_hold_id = :newHoldId,
                    held_by_buyer_id = :buyerId,
                    hold_expires_at = clock_timestamp() + (:holdSeconds * INTERVAL '1 second'),
                    version = version + 1,
                    updated_at = clock_timestamp()
                WHERE id = :seatId
                  AND event_id = :eventId
                  AND (
                      status = 'AVAILABLE'
                      OR (status = 'HELD' AND hold_expires_at <= clock_timestamp())
                  )
                RETURNING id, event_id, seat_code, section, price_cents, active_hold_id,
                          held_by_buyer_id, hold_expires_at, clock_timestamp() AS server_now
                """,
                new MapSqlParameterSource()
                        .addValue("newHoldId", newHoldId)
                        .addValue("buyerId", buyer.buyerId())
                        .addValue("holdSeconds", properties.holdDurationSeconds())
                        .addValue("seatId", seatId)
                        .addValue("eventId", eventId),
                (rs, rowNum) -> new SeatUpdateRow(
                        UUID.fromString(rs.getString("id")),
                        UUID.fromString(rs.getString("event_id")),
                        rs.getString("seat_code"),
                        rs.getString("section"),
                        rs.getLong("price_cents"),
                        UUID.fromString(rs.getString("active_hold_id")),
                        UUID.fromString(rs.getString("held_by_buyer_id")),
                        rs.getTimestamp("hold_expires_at").toInstant(),
                        rs.getTimestamp("server_now").toInstant()
                )
        );
        dbUpdateMsRef.set((System.nanoTime() - dbStartNs) / 1_000_000.0);

        if (updated.isEmpty()) {
            outcomeRef.set("CONFLICT");
            List<SeatStateRow> existing = jdbc.query("""
                    SELECT seat_code, status, held_by_buyer_id, hold_expires_at
                    FROM event_seats
                    WHERE id = :seatId AND event_id = :eventId
                    """,
                    new MapSqlParameterSource()
                            .addValue("seatId", seatId)
                            .addValue("eventId", eventId),
                    (rs, rowNum) -> new SeatStateRow(
                            rs.getString("seat_code"),
                            rs.getString("status"),
                            rs.getString("held_by_buyer_id") == null ? null : UUID.fromString(rs.getString("held_by_buyer_id"))
                    )
            );
            if (existing.isEmpty()) {
                throw new NotFoundException("SEAT_NOT_FOUND", "Seat not found for event");
            }
            SeatStateRow seat = existing.getFirst();
            if ("BOOKED".equals(seat.status())) {
                metricsRecorder.logActivity(
                        "HOLD_CONFLICT",
                        eventId,
                        seatId,
                        seat.seatCode(),
                        buyer.buyerId(),
                        null,
                        null,
                        "Booking conflict: seat " + seat.seatCode() + " is already booked",
                        null
                );
                throw new ConflictException("SEAT_ALREADY_BOOKED", "Seat " + seat.seatCode() + " has already been booked");
            }
            String msg = buyer.buyerId().equals(seat.heldByBuyerId())
                    ? "You already hold seat " + seat.seatCode()
                    : "Seat " + seat.seatCode() + " is currently held by another buyer";
            metricsRecorder.logActivity(
                    "HOLD_CONFLICT",
                    eventId,
                    seatId,
                    seat.seatCode(),
                    buyer.buyerId(),
                    null,
                    null,
                    "Booking conflict: " + msg,
                    null
            );
            throw new ConflictException("SEAT_ALREADY_HELD", msg);
        }

        SeatUpdateRow won = updated.getFirst();
        outcomeRef.set("SUCCEEDED");

        // Mark any prior expired active hold (or stale active hold) as EXPIRED/SUPERSEDED
        jdbc.update("""
                UPDATE holds
                SET status = CASE WHEN expires_at <= clock_timestamp() THEN 'EXPIRED' ELSE 'SUPERSEDED' END,
                    released_at = clock_timestamp(),
                    release_reason = 'RECLAIMED_AFTER_EXPIRY'
                WHERE seat_id = :seatId
                  AND status = 'ACTIVE'
                """,
                new MapSqlParameterSource("seatId", seatId)
        );

        // Mark any lingering PENDING checkout on prior expired hold as EXPIRED
        jdbc.update("""
                UPDATE checkout_attempts ca
                SET status = 'EXPIRED',
                    updated_at = clock_timestamp(),
                    completed_at = clock_timestamp()
                FROM holds h
                WHERE ca.hold_id = h.id
                  AND h.seat_id = :seatId
                  AND h.status = 'EXPIRED'
                  AND ca.status = 'PENDING'
                """,
                new MapSqlParameterSource("seatId", seatId)
        );

        jdbc.update("""
                INSERT INTO holds (id, event_id, seat_id, buyer_id, status, expires_at, created_at)
                VALUES (:holdId, :eventId, :seatId, :buyerId, 'ACTIVE', :expiresAt, :createdAt)
                """,
                new MapSqlParameterSource()
                        .addValue("holdId", newHoldId)
                        .addValue("eventId", eventId)
                        .addValue("seatId", seatId)
                        .addValue("buyerId", buyer.buyerId())
                        .addValue("expiresAt", java.sql.Timestamp.from(won.holdExpiresAt()))
                        .addValue("createdAt", java.sql.Timestamp.from(won.serverNow()))
        );

        metricsRecorder.logActivity(
                "HOLD_CREATED",
                eventId,
                seatId,
                won.seatCode(),
                buyer.buyerId(),
                newHoldId,
                null,
                buyer.displayName() + " held seat " + won.seatCode(),
                null
        );

        LiveEventMessage liveMsg = LiveEventMessage.seatChanged(
                "SEAT_HELD",
                eventId,
                seatId,
                won.seatCode(),
                "HELD",
                newHoldId,
                buyer.buyerId(),
                won.holdExpiresAt(),
                buyer.displayName() + " held seat " + won.seatCode(),
                properties.replicaId(),
                won.serverNow()
        );
        liveEventBroker.publishAfterCommit(liveMsg);

        HoldDtos.HoldResponse body = new HoldDtos.HoldResponse(
                newHoldId,
                eventId,
                seatId,
                won.seatCode(),
                won.section(),
                won.priceCents(),
                buyer.buyerId(),
                "ACTIVE",
                won.holdExpiresAt(),
                won.serverNow()
        );
        return new IdempotencyService.Outcome<>(HttpStatus.CREATED, body);
    }

    @Transactional(readOnly = true)
    public HoldDtos.HoldResponse getHold(UUID holdId, BuyerSession buyer) {
        List<HoldDtos.HoldResponse> rows = jdbc.query("""
                SELECT h.id AS hold_id, h.event_id, h.seat_id, s.seat_code, s.section, s.price_cents,
                       h.buyer_id,
                       CASE
                           WHEN h.status = 'ACTIVE' AND h.expires_at <= clock_timestamp() THEN 'EXPIRED'
                           ELSE h.status
                       END AS effective_status,
                       h.expires_at,
                       clock_timestamp() AS server_now
                FROM holds h
                JOIN event_seats s ON s.id = h.seat_id
                WHERE h.id = :holdId
                """,
                new MapSqlParameterSource("holdId", holdId),
                (rs, rowNum) -> new HoldDtos.HoldResponse(
                        UUID.fromString(rs.getString("hold_id")),
                        UUID.fromString(rs.getString("event_id")),
                        UUID.fromString(rs.getString("seat_id")),
                        rs.getString("seat_code"),
                        rs.getString("section"),
                        rs.getLong("price_cents"),
                        UUID.fromString(rs.getString("buyer_id")),
                        rs.getString("effective_status"),
                        rs.getTimestamp("expires_at").toInstant(),
                        rs.getTimestamp("server_now").toInstant()
                )
        );
        if (rows.isEmpty()) {
            throw new NotFoundException("HOLD_NOT_FOUND", "Hold not found");
        }
        HoldDtos.HoldResponse hold = rows.getFirst();
        if (!hold.buyerId().equals(buyer.buyerId())) {
            throw new ForbiddenException("HOLD_FORBIDDEN", "Hold belongs to another buyer session");
        }
        return hold;
    }

    @Transactional
    public HoldDtos.HoldResponse releaseHold(UUID holdId, BuyerSession buyer) {
        // Check hold first without locking holds before seat; then lock seat -> hold
        List<HoldOwnerRow> owners = jdbc.query("""
                SELECT id, event_id, seat_id, buyer_id
                FROM holds
                WHERE id = :holdId
                """,
                new MapSqlParameterSource("holdId", holdId),
                (rs, rowNum) -> new HoldOwnerRow(
                        UUID.fromString(rs.getString("id")),
                        UUID.fromString(rs.getString("event_id")),
                        UUID.fromString(rs.getString("seat_id")),
                        UUID.fromString(rs.getString("buyer_id"))
                )
        );
        if (owners.isEmpty()) {
            throw new NotFoundException("HOLD_NOT_FOUND", "Hold not found");
        }
        HoldOwnerRow owner = owners.getFirst();
        if (!owner.buyerId().equals(buyer.buyerId())) {
            throw new ForbiddenException("HOLD_FORBIDDEN", "Cannot release a hold owned by another buyer");
        }

        // Lock seat first to maintain global lock order (event_seats -> holds)
        List<String> releasedSeatCodes = jdbc.query("""
                UPDATE event_seats
                SET status = 'AVAILABLE',
                    active_hold_id = NULL,
                    held_by_buyer_id = NULL,
                    hold_expires_at = NULL,
                    version = version + 1,
                    updated_at = clock_timestamp()
                WHERE id = :seatId
                  AND status = 'HELD'
                  AND active_hold_id = :holdId
                RETURNING seat_code
                """,
                new MapSqlParameterSource()
                        .addValue("seatId", owner.seatId())
                        .addValue("holdId", holdId),
                (rs, rowNum) -> rs.getString("seat_code")
        );

        int updatedHolds = jdbc.update("""
                UPDATE holds
                SET status = 'RELEASED',
                    released_at = clock_timestamp(),
                    release_reason = 'BUYER_RELEASED'
                WHERE id = :holdId
                  AND status = 'ACTIVE'
                """,
                new MapSqlParameterSource("holdId", holdId)
        );

        if (updatedHolds == 0 && releasedSeatCodes.isEmpty()) {
            throw new ConflictException("HOLD_NOT_ACTIVE", "Hold is no longer active and cannot be released");
        }

        String seatCode = releasedSeatCodes.isEmpty() ? "" : releasedSeatCodes.getFirst();
        metricsRecorder.logActivity(
                "HOLD_RELEASED",
                owner.eventId(),
                owner.seatId(),
                seatCode,
                buyer.buyerId(),
                holdId,
                null,
                buyer.displayName() + " released hold on seat " + seatCode,
                null
        );

        HoldDtos.HoldResponse snapshot = getHold(holdId, buyer);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                liveEventBroker.notifyAllInstances(LiveEventMessage.seatChanged(
                        "SEAT_RELEASED",
                        owner.eventId(),
                        owner.seatId(),
                        seatCode,
                        "AVAILABLE",
                        null,
                        null,
                        null,
                        buyer.displayName() + " released seat " + seatCode,
                        properties.replicaId(),
                        snapshot.serverNow()
                ));
            }
        });
        return snapshot;
    }

    private record SeatUpdateRow(
            UUID seatId,
            UUID eventId,
            String seatCode,
            String section,
            long priceCents,
            UUID activeHoldId,
            UUID heldByBuyerId,
            Instant holdExpiresAt,
            Instant serverNow
    ) {}

    private record SeatStateRow(String seatCode, String status, UUID heldByBuyerId) {}

    private record HoldOwnerRow(UUID holdId, UUID eventId, UUID seatId, UUID buyerId) {}
}
