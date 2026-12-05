package com.dropengine.api.checkout;

import com.dropengine.api.common.BadRequestException;
import com.dropengine.api.common.ConflictException;
import com.dropengine.api.common.ForbiddenException;
import com.dropengine.api.common.HashUtils;
import com.dropengine.api.common.NotFoundException;
import com.dropengine.api.config.DropEngineProperties;
import com.dropengine.api.idempotency.IdempotencyService;
import com.dropengine.api.live.LiveEventBroker;
import com.dropengine.api.live.LiveEventMessage;
import com.dropengine.api.ops.MetricsRecorder;
import com.dropengine.api.outbox.OutboxRelay;
import com.dropengine.api.outbox.PaymentEvents;
import com.dropengine.api.session.BuyerSession;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class CheckoutService {

    private static final String OP_START_CHECKOUT = "START_CHECKOUT";

    private final NamedParameterJdbcTemplate jdbc;
    private final IdempotencyService idempotencyService;
    private final OutboxRelay outboxRelay;
    private final LiveEventBroker liveEventBroker;
    private final MetricsRecorder metricsRecorder;
    private final ObjectMapper objectMapper;
    private final DropEngineProperties properties;

    public CheckoutService(
            NamedParameterJdbcTemplate jdbc,
            IdempotencyService idempotencyService,
            OutboxRelay outboxRelay,
            LiveEventBroker liveEventBroker,
            MetricsRecorder metricsRecorder,
            ObjectMapper objectMapper,
            DropEngineProperties properties
    ) {
        this.jdbc = jdbc;
        this.idempotencyService = idempotencyService;
        this.outboxRelay = outboxRelay;
        this.liveEventBroker = liveEventBroker;
        this.metricsRecorder = metricsRecorder;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    public IdempotencyService.ExecutionResult<CheckoutDtos.CheckoutAttemptResponse> startCheckout(
            UUID holdId,
            String requestedPaymentMode,
            BuyerSession buyer,
            String idempotencyKey
    ) {
        String paymentMode = normalizePaymentMode(requestedPaymentMode);
        String requestHash = HashUtils.sha256Hex(OP_START_CHECKOUT + ":" + holdId + ":" + paymentMode);

        IdempotencyService.ExecutionResult<CheckoutDtos.CheckoutAttemptResponse> result = idempotencyService.execute(
                buyer.buyerId(),
                OP_START_CHECKOUT,
                idempotencyKey,
                requestHash,
                CheckoutDtos.CheckoutAttemptResponse.class,
                () -> executeStartCheckout(holdId, paymentMode, buyer)
        );
        if (!result.replayed() && result.httpStatus() == HttpStatus.CREATED.value()) {
            outboxRelay.triggerPublishPass();
        }
        return result;
    }

    private IdempotencyService.Outcome<CheckoutDtos.CheckoutAttemptResponse> executeStartCheckout(
            UUID holdId,
            String paymentMode,
            BuyerSession buyer
    ) {
        List<HoldLookup> holdLookup = jdbc.query("""
                SELECT id, event_id, seat_id, buyer_id
                FROM holds
                WHERE id = :holdId
                """,
                new MapSqlParameterSource("holdId", holdId),
                (rs, rowNum) -> new HoldLookup(
                        UUID.fromString(rs.getString("id")),
                        UUID.fromString(rs.getString("event_id")),
                        UUID.fromString(rs.getString("seat_id")),
                        UUID.fromString(rs.getString("buyer_id"))
                )
        );
        if (holdLookup.isEmpty()) {
            throw new NotFoundException("HOLD_NOT_FOUND", "Hold not found: " + holdId);
        }
        HoldLookup lookup = holdLookup.getFirst();
        if (!lookup.buyerId().equals(buyer.buyerId())) {
            throw new ForbiddenException("HOLD_FORBIDDEN", "Hold belongs to another buyer session");
        }

        // Strict lock order: event_seats -> holds -> checkout_attempts
        SeatLockRow seat = jdbc.queryForObject("""
                SELECT id, seat_code, price_cents, status, active_hold_id, clock_timestamp() AS db_now
                FROM event_seats
                WHERE id = :seatId
                FOR UPDATE
                """,
                new MapSqlParameterSource("seatId", lookup.seatId()),
                (rs, rowNum) -> new SeatLockRow(
                        UUID.fromString(rs.getString("id")),
                        rs.getString("seat_code"),
                        rs.getLong("price_cents"),
                        rs.getString("status"),
                        rs.getString("active_hold_id") == null ? null : UUID.fromString(rs.getString("active_hold_id")),
                        rs.getTimestamp("db_now").toInstant()
                )
        );

        HoldLockRow hold = jdbc.queryForObject("""
                SELECT id, status, expires_at
                FROM holds
                WHERE id = :holdId
                FOR UPDATE
                """,
                new MapSqlParameterSource("holdId", holdId),
                (rs, rowNum) -> new HoldLockRow(
                        UUID.fromString(rs.getString("id")),
                        rs.getString("status"),
                        rs.getTimestamp("expires_at").toInstant()
                )
        );

        if ("CONFIRMED".equals(hold.status())) {
            throw new ConflictException("HOLD_ALREADY_CONFIRMED", "Hold is already confirmed");
        }

        boolean expiredByClock = !hold.expiresAt().isAfter(seat.dbNow());
        if (!"ACTIVE".equals(hold.status())
                || expiredByClock
                || !"HELD".equals(seat.status())
                || !holdId.equals(seat.activeHoldId())) {
            if ("ACTIVE".equals(hold.status()) && expiredByClock) {
                jdbc.update("""
                        UPDATE holds
                        SET status = 'EXPIRED',
                            released_at = clock_timestamp(),
                            release_reason = 'EXPIRED_BEFORE_CHECKOUT'
                        WHERE id = :holdId AND status = 'ACTIVE'
                        """,
                        new MapSqlParameterSource("holdId", holdId)
                );
                if ("HELD".equals(seat.status()) && holdId.equals(seat.activeHoldId())) {
                    jdbc.update("""
                            UPDATE event_seats
                            SET status = 'AVAILABLE',
                                active_hold_id = NULL,
                                held_by_buyer_id = NULL,
                                hold_expires_at = NULL,
                                version = version + 1,
                                updated_at = clock_timestamp()
                            WHERE id = :seatId AND active_hold_id = :holdId
                            """,
                            new MapSqlParameterSource()
                                    .addValue("seatId", seat.seatId())
                                    .addValue("holdId", holdId)
                    );
                }
            }
            throw new ConflictException("HOLD_EXPIRED", "Hold on seat " + seat.seatCode() + " has expired or is no longer active");
        }

        List<String> existingActiveAttempts = jdbc.query("""
                SELECT status
                FROM checkout_attempts
                WHERE hold_id = :holdId
                  AND status IN ('PENDING', 'CONFIRMED')
                FOR UPDATE
                """,
                new MapSqlParameterSource("holdId", holdId),
                (rs, rowNum) -> rs.getString("status")
        );
        if (!existingActiveAttempts.isEmpty()) {
            throw new ConflictException(
                    "CHECKOUT_ALREADY_IN_PROGRESS",
                    "A checkout attempt is already " + existingActiveAttempts.getFirst() + " for this hold"
            );
        }

        UUID attemptId = UUID.randomUUID();
        UUID outboxEventId = UUID.randomUUID();
        Instant createdAt = jdbc.queryForObject("""
                INSERT INTO checkout_attempts (
                    id, hold_id, event_id, seat_id, buyer_id, amount_cents,
                    payment_mode, status, created_at, updated_at
                ) VALUES (
                    :id, :holdId, :eventId, :seatId, :buyerId, :amountCents,
                    :paymentMode, 'PENDING', clock_timestamp(), clock_timestamp()
                )
                RETURNING created_at
                """,
                new MapSqlParameterSource()
                        .addValue("id", attemptId)
                        .addValue("holdId", holdId)
                        .addValue("eventId", lookup.eventId())
                        .addValue("seatId", seat.seatId())
                        .addValue("buyerId", buyer.buyerId())
                        .addValue("amountCents", seat.priceCents())
                        .addValue("paymentMode", paymentMode),
                (rs, rowNum) -> rs.getTimestamp("created_at").toInstant()
        );

        PaymentEvents.PaymentRequestedEvent paymentRequested = new PaymentEvents.PaymentRequestedEvent(
                outboxEventId,
                attemptId,
                holdId,
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                buyer.buyerId(),
                seat.priceCents(),
                paymentMode,
                hold.expiresAt(),
                createdAt
        );
        String payloadJson = serializeEvent(paymentRequested);

        jdbc.update("""
                INSERT INTO outbox_events (
                    id, aggregate_type, aggregate_id, event_type, topic, partition_key,
                    payload, status, attempts, max_attempts, next_retry_at, created_at
                ) VALUES (
                    :id, 'CHECKOUT_ATTEMPT', :aggregateId, 'PaymentRequested', :topic, :partitionKey,
                    :payload, 'PENDING', 0, :maxAttempts, clock_timestamp(), clock_timestamp()
                )
                """,
                new MapSqlParameterSource()
                        .addValue("id", outboxEventId)
                        .addValue("aggregateId", attemptId)
                        .addValue("topic", properties.topics().paymentRequests())
                        .addValue("partitionKey", attemptId.toString())
                        .addValue("payload", payloadJson)
                        .addValue("maxAttempts", properties.outbox().maxAttempts())
        );

        metricsRecorder.incrementCheckoutStarted();
        metricsRecorder.logActivity(
                "CHECKOUT_STARTED",
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                buyer.buyerId(),
                holdId,
                attemptId,
                buyer.displayName() + " started checkout for seat " + seat.seatCode(),
                null
        );

        liveEventBroker.publishAfterCommit(LiveEventMessage.checkoutUpdated(
                "CHECKOUT_PENDING",
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                "HELD",
                holdId,
                buyer.buyerId(),
                hold.expiresAt(),
                attemptId,
                "PENDING",
                null,
                "Checkout queued in outbox for seat " + seat.seatCode(),
                properties.replicaId(),
                createdAt
        ));

        CheckoutDtos.CheckoutAttemptResponse body = new CheckoutDtos.CheckoutAttemptResponse(
                attemptId,
                holdId,
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                buyer.buyerId(),
                seat.priceCents(),
                paymentMode,
                "PENDING",
                null,
                null,
                false,
                null,
                null,
                null,
                null,
                hold.expiresAt(),
                createdAt,
                createdAt,
                null
        );
        return new IdempotencyService.Outcome<>(HttpStatus.CREATED, body);
    }

    @Transactional(readOnly = true)
    public CheckoutDtos.CheckoutAttemptResponse getCheckoutAttempt(UUID attemptId, BuyerSession buyer) {
        List<CheckoutDtos.CheckoutAttemptResponse> rows = jdbc.query("""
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
                WHERE ca.id = :attemptId
                """,
                new MapSqlParameterSource("attemptId", attemptId),
                (rs, rowNum) -> new CheckoutDtos.CheckoutAttemptResponse(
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
                        rs.getString("booking_id") == null ? null : UUID.fromString(rs.getString("booking_id")),
                        rs.getString("ticket_reference"),
                        rs.getTimestamp("hold_expires_at").toInstant(),
                        rs.getTimestamp("server_now").toInstant(),
                        rs.getTimestamp("created_at").toInstant(),
                        toInstant(rs.getTimestamp("completed_at"))
                )
        );
        if (rows.isEmpty()) {
            throw new NotFoundException("CHECKOUT_NOT_FOUND", "Checkout attempt not found");
        }
        CheckoutDtos.CheckoutAttemptResponse response = rows.getFirst();
        if (!response.buyerId().equals(buyer.buyerId())) {
            throw new ForbiddenException("CHECKOUT_FORBIDDEN", "Checkout attempt belongs to another buyer");
        }
        return response;
    }

    @Transactional(readOnly = true)
    public CheckoutDtos.TicketResponse getTicket(String ticketReference, BuyerSession buyer) {
        List<TicketRow> rows = jdbc.query("""
                SELECT t.id AS ticket_id,
                       t.booking_id,
                       t.ticket_code,
                       t.event_id,
                       e.name AS event_name,
                       t.seat_id,
                       s.seat_code,
                       s.section,
                       b.amount_cents,
                       t.buyer_id,
                       t.issued_at
                FROM tickets t
                JOIN bookings b ON b.id = t.booking_id
                JOIN events e ON e.id = t.event_id
                JOIN event_seats s ON s.id = t.seat_id
                WHERE t.ticket_code = :ticketCode
                """,
                new MapSqlParameterSource("ticketCode", ticketReference),
                (rs, rowNum) -> new TicketRow(
                        UUID.fromString(rs.getString("ticket_id")),
                        UUID.fromString(rs.getString("booking_id")),
                        rs.getString("ticket_code"),
                        UUID.fromString(rs.getString("event_id")),
                        rs.getString("event_name"),
                        UUID.fromString(rs.getString("seat_id")),
                        rs.getString("seat_code"),
                        rs.getString("section"),
                        rs.getLong("amount_cents"),
                        UUID.fromString(rs.getString("buyer_id")),
                        rs.getTimestamp("issued_at").toInstant()
                )
        );
        if (rows.isEmpty()) {
            throw new NotFoundException("TICKET_NOT_FOUND", "Ticket not found: " + ticketReference);
        }
        TicketRow ticket = rows.getFirst();
        if (!ticket.buyerId().equals(buyer.buyerId())) {
            throw new ForbiddenException("TICKET_FORBIDDEN", "Ticket belongs to another buyer session");
        }
        return new CheckoutDtos.TicketResponse(
                ticket.ticketId(),
                ticket.bookingId(),
                ticket.ticketCode(),
                ticket.eventId(),
                ticket.eventName(),
                ticket.seatId(),
                ticket.seatCode(),
                ticket.section(),
                ticket.amountCents(),
                ticket.issuedAt()
        );
    }

    private String normalizePaymentMode(String mode) {
        if (mode == null || mode.isBlank()) {
            return "SUCCEED";
        }
        String upper = mode.trim().toUpperCase();
        if (!"SUCCEED".equals(upper) && !"FAIL".equals(upper)) {
            throw new BadRequestException("INVALID_PAYMENT_MODE", "paymentMode must be SUCCEED or FAIL");
        }
        return upper;
    }

    private String serializeEvent(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize payment request event", e);
        }
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    private record HoldLookup(UUID holdId, UUID eventId, UUID seatId, UUID buyerId) {}
    private record SeatLockRow(UUID seatId, String seatCode, long priceCents, String status, UUID activeHoldId, Instant dbNow) {}
    private record HoldLockRow(UUID holdId, String status, Instant expiresAt) {}
    private record TicketRow(
            UUID ticketId,
            UUID bookingId,
            String ticketCode,
            UUID eventId,
            String eventName,
            UUID seatId,
            String seatCode,
            String section,
            long amountCents,
            UUID buyerId,
            Instant issuedAt
    ) {}
}
