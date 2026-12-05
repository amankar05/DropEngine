package com.dropengine.api.session;

import com.dropengine.api.reservation.HoldDtos;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/buyers/me")
public class BuyerStateController {

    private final BuyerSessionService sessionService;
    private final NamedParameterJdbcTemplate jdbc;

    public BuyerStateController(BuyerSessionService sessionService, NamedParameterJdbcTemplate jdbc) {
        this.sessionService = sessionService;
        this.jdbc = jdbc;
    }

    @GetMapping("/state")
    public BuyerStateResponse getMyState(
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);

        Instant serverNow = jdbc.queryForObject(
                "SELECT clock_timestamp()",
                new MapSqlParameterSource(),
                (rs, rowNum) -> rs.getTimestamp(1).toInstant()
        );

        List<HoldDtos.HoldResponse> activeHolds = jdbc.query("""
                SELECT h.id AS hold_id, h.event_id, h.seat_id, s.seat_code, s.section, s.price_cents,
                       h.buyer_id, h.status, h.expires_at, clock_timestamp() AS server_now
                FROM holds h
                JOIN event_seats s ON s.id = h.seat_id
                WHERE h.buyer_id = :buyerId
                  AND h.status = 'ACTIVE'
                  AND h.expires_at > clock_timestamp()
                ORDER BY h.created_at DESC
                """,
                new MapSqlParameterSource("buyerId", buyer.buyerId()),
                (rs, rowNum) -> new HoldDtos.HoldResponse(
                        UUID.fromString(rs.getString("hold_id")),
                        UUID.fromString(rs.getString("event_id")),
                        UUID.fromString(rs.getString("seat_id")),
                        rs.getString("seat_code"),
                        rs.getString("section"),
                        rs.getLong("price_cents"),
                        UUID.fromString(rs.getString("buyer_id")),
                        rs.getString("status"),
                        rs.getTimestamp("expires_at").toInstant(),
                        rs.getTimestamp("server_now").toInstant()
                )
        );

        List<CheckoutAttemptSnapshot> recentCheckouts = jdbc.query("""
                SELECT ca.id AS attempt_id,
                       ca.hold_id,
                       ca.event_id,
                       ca.seat_id,
                       s.seat_code,
                       ca.buyer_id,
                       ca.amount_cents,
                       ca.payment_mode,
                       CASE
                           WHEN ca.status = 'PENDING' AND h.expires_at <= clock_timestamp() THEN 'EXPIRED'
                           ELSE ca.status
                       END AS effective_status,
                       ca.failure_reason,
                       ca.payment_reference,
                       ca.reversal_recorded,
                       ca.reversal_reference,
                       ca.reversal_reason,
                       ca.booking_id,
                       b.ticket_reference,
                       h.expires_at AS hold_expires_at,
                       clock_timestamp() AS server_now,
                       ca.created_at,
                       ca.completed_at
                FROM checkout_attempts ca
                JOIN holds h ON h.id = ca.hold_id
                JOIN event_seats s ON s.id = ca.seat_id
                LEFT JOIN bookings b ON b.id = ca.booking_id
                WHERE ca.buyer_id = :buyerId
                ORDER BY ca.created_at DESC
                LIMIT 10
                """,
                new MapSqlParameterSource("buyerId", buyer.buyerId()),
                (rs, rowNum) -> new CheckoutAttemptSnapshot(
                        UUID.fromString(rs.getString("attempt_id")),
                        UUID.fromString(rs.getString("hold_id")),
                        UUID.fromString(rs.getString("event_id")),
                        UUID.fromString(rs.getString("seat_id")),
                        rs.getString("seat_code"),
                        UUID.fromString(rs.getString("buyer_id")),
                        rs.getLong("amount_cents"),
                        rs.getString("payment_mode"),
                        rs.getString("effective_status"),
                        rs.getString("failure_reason"),
                        rs.getString("payment_reference"),
                        rs.getBoolean("reversal_recorded"),
                        rs.getString("reversal_reference"),
                        rs.getString("reversal_reason"),
                        toUuid(rs.getString("booking_id")),
                        rs.getString("ticket_reference"),
                        rs.getTimestamp("hold_expires_at").toInstant(),
                        rs.getTimestamp("server_now").toInstant(),
                        rs.getTimestamp("created_at").toInstant(),
                        toInstant(rs.getTimestamp("completed_at"))
                )
        );

        return new BuyerStateResponse(
                buyer.buyerId(),
                buyer.displayName(),
                serverNow,
                activeHolds,
                recentCheckouts
        );
    }

    private static UUID toUuid(String raw) {
        return raw == null ? null : UUID.fromString(raw);
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    public record CheckoutAttemptSnapshot(
            UUID attemptId,
            UUID holdId,
            UUID eventId,
            UUID seatId,
            String seatCode,
            UUID buyerId,
            long amountCents,
            String paymentMode,
            String status,
            String failureReason,
            String paymentReference,
            boolean reversalRecorded,
            String reversalReference,
            String reversalReason,
            UUID bookingId,
            String ticketReference,
            Instant holdExpiresAt,
            Instant serverNow,
            Instant createdAt,
            Instant completedAt
    ) {}

    public record BuyerStateResponse(
            UUID buyerId,
            String displayName,
            Instant serverNow,
            List<HoldDtos.HoldResponse> activeHolds,
            List<CheckoutAttemptSnapshot> recentCheckouts
    ) {}
}
