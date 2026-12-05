package com.dropengine.api.checkout;

import com.dropengine.api.config.DropEngineProperties;
import com.dropengine.api.live.LiveEventBroker;
import com.dropengine.api.live.LiveEventMessage;
import com.dropengine.api.ops.MetricsRecorder;
import com.dropengine.api.outbox.PaymentEvents;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
public class PaymentResultConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentResultConsumer.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate txTemplate;
    private final ObjectMapper objectMapper;
    private final LiveEventBroker liveEventBroker;
    private final MetricsRecorder metricsRecorder;
    private final DropEngineProperties properties;

    public PaymentResultConsumer(
            NamedParameterJdbcTemplate jdbc,
            PlatformTransactionManager txManager,
            ObjectMapper objectMapper,
            LiveEventBroker liveEventBroker,
            MetricsRecorder metricsRecorder,
            DropEngineProperties properties
    ) {
        this.jdbc = jdbc;
        this.txTemplate = new TransactionTemplate(txManager);
        this.objectMapper = objectMapper;
        this.liveEventBroker = liveEventBroker;
        this.metricsRecorder = metricsRecorder;
        this.properties = properties;
    }

    @KafkaListener(
            id = "paymentResultsListener",
            topics = "${dropengine.topics.payment-results}",
            groupId = "dropengine-api",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onPaymentResult(String payload, Acknowledgment acknowledgment) {
        PaymentEvents.PaymentResultEvent event = parseEvent(payload);
        LiveEventMessage liveMessage = processResultTransactionally(event);
        acknowledgment.acknowledge();
        if (liveMessage != null) {
            liveEventBroker.notifyAllInstances(liveMessage);
        }
    }

    public LiveEventMessage processResultTransactionally(PaymentEvents.PaymentResultEvent event) {
        return txTemplate.execute(status -> {
            List<UUID> insertedProcessed = jdbc.query("""
                    INSERT INTO processed_events (
                        event_id, consumer_group, event_type, checkout_attempt_id, outcome, processed_at
                    ) VALUES (
                        :eventId, 'dropengine-api', 'PaymentResult', :attemptId, :outcome, clock_timestamp()
                    )
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    new MapSqlParameterSource()
                            .addValue("eventId", event.eventId())
                            .addValue("attemptId", event.checkoutAttemptId())
                            .addValue("outcome", event.outcome()),
                    (rs, rowNum) -> UUID.fromString(rs.getString("event_id"))
            );

            if (insertedProcessed.isEmpty()) {
                metricsRecorder.incrementPaymentDeduplicated();
                metricsRecorder.logActivity(
                        "PAYMENT_DEDUPLICATED",
                        event.eventIdRef(),
                        event.seatId(),
                        null,
                        event.buyerId(),
                        event.holdId(),
                        event.checkoutAttemptId(),
                        "Duplicate PaymentResult ignored (eventId=" + event.eventId() + ")",
                        null
                );
                return LiveEventMessage.checkoutUpdated(
                        "PAYMENT_DEDUPLICATED",
                        event.eventIdRef(),
                        event.seatId(),
                        null,
                        null,
                        event.holdId(),
                        event.buyerId(),
                        null,
                        event.checkoutAttemptId(),
                        null,
                        null,
                        "Duplicate payment result deduplicated (eventId=" + event.eventId() + ")",
                        properties.replicaId(),
                        Instant.now()
                );
            }

            List<AttemptLookup> attemptLookup = jdbc.query("""
                    SELECT id, hold_id, event_id, seat_id, buyer_id, amount_cents
                    FROM checkout_attempts
                    WHERE id = :attemptId
                    """,
                    new MapSqlParameterSource("attemptId", event.checkoutAttemptId()),
                    (rs, rowNum) -> new AttemptLookup(
                            UUID.fromString(rs.getString("id")),
                            UUID.fromString(rs.getString("hold_id")),
                            UUID.fromString(rs.getString("event_id")),
                            UUID.fromString(rs.getString("seat_id")),
                            UUID.fromString(rs.getString("buyer_id")),
                            rs.getLong("amount_cents")
                    )
            );
            if (attemptLookup.isEmpty()) {
                throw new IllegalStateException("Unknown checkoutAttemptId in PaymentResult: " + event.checkoutAttemptId());
            }
            AttemptLookup lookup = attemptLookup.getFirst();

            // Acquire locks in strict global order: event_seats -> holds -> checkout_attempts
            SeatLockRow seat = jdbc.queryForObject("""
                    SELECT id, seat_code, status, active_hold_id, clock_timestamp() AS db_now
                    FROM event_seats
                    WHERE id = :seatId
                    FOR UPDATE
                    """,
                    new MapSqlParameterSource("seatId", lookup.seatId()),
                    (rs, rowNum) -> new SeatLockRow(
                            UUID.fromString(rs.getString("id")),
                            rs.getString("seat_code"),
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
                    new MapSqlParameterSource("holdId", lookup.holdId()),
                    (rs, rowNum) -> new HoldLockRow(
                            UUID.fromString(rs.getString("id")),
                            rs.getString("status"),
                            rs.getTimestamp("expires_at").toInstant()
                    )
            );

            String currentAttemptStatus = jdbc.queryForObject("""
                    SELECT status
                    FROM checkout_attempts
                    WHERE id = :attemptId
                    FOR UPDATE
                    """,
                    new MapSqlParameterSource("attemptId", lookup.attemptId()),
                    String.class
            );

            if ("CONFIRMED".equals(currentAttemptStatus)) {
                return null;
            }

            if ("FAILED".equalsIgnoreCase(event.outcome())) {
                return handlePaymentFailure(event, lookup, seat, hold);
            }
            if ("SUCCEEDED".equalsIgnoreCase(event.outcome())) {
                return handlePaymentSuccess(event, lookup, seat, hold);
            }
            throw new IllegalArgumentException("Unsupported payment outcome: " + event.outcome());
        });
    }

    private LiveEventMessage handlePaymentFailure(
            PaymentEvents.PaymentResultEvent event,
            AttemptLookup lookup,
            SeatLockRow seat,
            HoldLockRow hold
    ) {
        String reason = event.failureReason() != null ? event.failureReason() : "Simulated payment declined";
        jdbc.update("""
                UPDATE checkout_attempts
                SET status = 'FAILED',
                    failure_reason = :reason,
                    payment_reference = :paymentRef,
                    completed_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE id = :attemptId
                """,
                new MapSqlParameterSource()
                        .addValue("attemptId", lookup.attemptId())
                        .addValue("reason", reason)
                        .addValue("paymentRef", event.paymentReference())
        );

        boolean holdStillActive = "ACTIVE".equals(hold.status())
                && hold.expiresAt().isAfter(seat.dbNow())
                && "HELD".equals(seat.status())
                && lookup.holdId().equals(seat.activeHoldId());

        String nextSeatStatus = seat.status();
        if (!holdStillActive && "ACTIVE".equals(hold.status()) && !hold.expiresAt().isAfter(seat.dbNow())) {
            jdbc.update("""
                    UPDATE holds
                    SET status = 'EXPIRED',
                        released_at = clock_timestamp(),
                        release_reason = 'EXPIRED_ON_FAILED_PAYMENT'
                    WHERE id = :holdId AND status = 'ACTIVE'
                    """,
                    new MapSqlParameterSource("holdId", lookup.holdId())
            );
            if ("HELD".equals(seat.status()) && lookup.holdId().equals(seat.activeHoldId())) {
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
                                .addValue("holdId", lookup.holdId())
                );
                nextSeatStatus = "AVAILABLE";
            }
        }

        metricsRecorder.incrementPaymentFailed();
        metricsRecorder.logActivity(
                "PAYMENT_FAILED",
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                lookup.buyerId(),
                lookup.holdId(),
                lookup.attemptId(),
                "Payment failed for seat " + seat.seatCode() + ": " + reason,
                null
        );

        return LiveEventMessage.checkoutUpdated(
                "CHECKOUT_FAILED",
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                nextSeatStatus,
                "AVAILABLE".equals(nextSeatStatus) ? null : lookup.holdId(),
                "AVAILABLE".equals(nextSeatStatus) ? null : lookup.buyerId(),
                "AVAILABLE".equals(nextSeatStatus) ? null : hold.expiresAt(),
                lookup.attemptId(),
                "FAILED",
                null,
                "Payment failed for seat " + seat.seatCode() + ": " + reason,
                properties.replicaId(),
                seat.dbNow()
        );
    }

    private LiveEventMessage handlePaymentSuccess(
            PaymentEvents.PaymentResultEvent event,
            AttemptLookup lookup,
            SeatLockRow seat,
            HoldLockRow hold
    ) {
        boolean ownsActiveHold = "ACTIVE".equals(hold.status())
                && hold.expiresAt().isAfter(seat.dbNow())
                && "HELD".equals(seat.status())
                && lookup.holdId().equals(seat.activeHoldId());

        if (ownsActiveHold) {
            int seatBooked = jdbc.update("""
                    UPDATE event_seats
                    SET status = 'BOOKED',
                        hold_expires_at = NULL,
                        version = version + 1,
                        updated_at = clock_timestamp()
                    WHERE id = :seatId
                      AND status = 'HELD'
                      AND active_hold_id = :holdId
                    """,
                    new MapSqlParameterSource()
                            .addValue("seatId", seat.seatId())
                            .addValue("holdId", lookup.holdId())
            );
            if (seatBooked != 1) {
                throw new IllegalStateException("Expected to book seat " + seat.seatId() + " for hold " + lookup.holdId());
            }

            jdbc.update("""
                    UPDATE holds
                    SET status = 'CONFIRMED',
                        released_at = clock_timestamp(),
                        release_reason = 'BOOKING_CONFIRMED'
                    WHERE id = :holdId AND status = 'ACTIVE'
                    """,
                    new MapSqlParameterSource("holdId", lookup.holdId())
            );

            UUID bookingId = UUID.randomUUID();
            UUID ticketId = UUID.randomUUID();
            String ticketReference = "DRP-" + bookingId.toString().substring(0, 8).toUpperCase();

            jdbc.update("""
                    INSERT INTO bookings (
                        id, event_id, seat_id, hold_id, checkout_attempt_id, buyer_id,
                        ticket_reference, amount_cents, created_at
                    ) VALUES (
                        :bookingId, :eventId, :seatId, :holdId, :attemptId, :buyerId,
                        :ticketRef, :amountCents, clock_timestamp()
                    )
                    """,
                    new MapSqlParameterSource()
                            .addValue("bookingId", bookingId)
                            .addValue("eventId", lookup.eventId())
                            .addValue("seatId", seat.seatId())
                            .addValue("holdId", lookup.holdId())
                            .addValue("attemptId", lookup.attemptId())
                            .addValue("buyerId", lookup.buyerId())
                            .addValue("ticketRef", ticketReference)
                            .addValue("amountCents", lookup.amountCents())
            );

            jdbc.update("""
                    INSERT INTO tickets (
                        id, booking_id, event_id, seat_id, buyer_id, ticket_code, issued_at
                    ) VALUES (
                        :ticketId, :bookingId, :eventId, :seatId, :buyerId, :ticketCode, clock_timestamp()
                    )
                    """,
                    new MapSqlParameterSource()
                            .addValue("ticketId", ticketId)
                            .addValue("bookingId", bookingId)
                            .addValue("eventId", lookup.eventId())
                            .addValue("seatId", seat.seatId())
                            .addValue("buyerId", lookup.buyerId())
                            .addValue("ticketCode", ticketReference)
            );

            jdbc.update("""
                    UPDATE checkout_attempts
                    SET status = 'CONFIRMED',
                        payment_reference = :paymentRef,
                        booking_id = :bookingId,
                        completed_at = clock_timestamp(),
                        updated_at = clock_timestamp()
                    WHERE id = :attemptId
                    """,
                    new MapSqlParameterSource()
                            .addValue("attemptId", lookup.attemptId())
                            .addValue("paymentRef", event.paymentReference())
                            .addValue("bookingId", bookingId)
            );

            metricsRecorder.incrementBookingConfirmed();
            metricsRecorder.logActivity(
                    "BOOKING_CONFIRMED",
                    lookup.eventId(),
                    seat.seatId(),
                    seat.seatCode(),
                    lookup.buyerId(),
                    lookup.holdId(),
                    lookup.attemptId(),
                    "Booking confirmed for seat " + seat.seatCode() + " (Ticket " + ticketReference + ")",
                    null
            );

            return LiveEventMessage.checkoutUpdated(
                    "BOOKING_CONFIRMED",
                    lookup.eventId(),
                    seat.seatId(),
                    seat.seatCode(),
                    "BOOKED",
                    lookup.holdId(),
                    lookup.buyerId(),
                    null,
                    lookup.attemptId(),
                    "CONFIRMED",
                    ticketReference,
                    "Booking confirmed for seat " + seat.seatCode() + " (" + ticketReference + ")",
                    properties.replicaId(),
                    seat.dbNow()
            );
        }

        // Hold expired or seat was reassigned -> record simulated reversal and issue NO ticket
        String reversalRef = "REV-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        String reversalReason = "Payment succeeded after hold expiry or reassignment; simulated reversal recorded and no ticket issued";

        jdbc.update("""
                INSERT INTO payment_reversals (
                    id, checkout_attempt_id, hold_id, event_id, seat_id, buyer_id,
                    payment_reference, reversal_reference, amount_cents, reason, created_at
                ) VALUES (
                    :id, :attemptId, :holdId, :eventId, :seatId, :buyerId,
                    :paymentRef, :reversalRef, :amountCents, :reason, clock_timestamp()
                )
                ON CONFLICT (checkout_attempt_id) DO NOTHING
                """,
                new MapSqlParameterSource()
                        .addValue("id", UUID.randomUUID())
                        .addValue("attemptId", lookup.attemptId())
                        .addValue("holdId", lookup.holdId())
                        .addValue("eventId", lookup.eventId())
                        .addValue("seatId", seat.seatId())
                        .addValue("buyerId", lookup.buyerId())
                        .addValue("paymentRef", event.paymentReference() == null ? "PAY-LATE" : event.paymentReference())
                        .addValue("reversalRef", reversalRef)
                        .addValue("amountCents", lookup.amountCents())
                        .addValue("reason", reversalReason)
        );

        jdbc.update("""
                UPDATE checkout_attempts
                SET status = 'EXPIRED',
                    payment_reference = :paymentRef,
                    reversal_recorded = TRUE,
                    reversal_reference = :reversalRef,
                    reversal_reason = :reversalReason,
                    completed_at = COALESCE(completed_at, clock_timestamp()),
                    updated_at = clock_timestamp()
                WHERE id = :attemptId
                """,
                new MapSqlParameterSource()
                        .addValue("attemptId", lookup.attemptId())
                        .addValue("paymentRef", event.paymentReference())
                        .addValue("reversalRef", reversalRef)
                        .addValue("reversalReason", reversalReason)
        );

        if ("ACTIVE".equals(hold.status())) {
            jdbc.update("""
                    UPDATE holds
                    SET status = 'EXPIRED',
                        released_at = clock_timestamp(),
                        release_reason = 'EXPIRED_BEFORE_PAYMENT_CONFIRMATION'
                    WHERE id = :holdId AND status = 'ACTIVE'
                    """,
                    new MapSqlParameterSource("holdId", lookup.holdId())
            );
        }

        String nextSeatStatus = seat.status();
        UUID nextHoldId = seat.activeHoldId();
        UUID nextBuyerId = null;
        if ("HELD".equals(seat.status()) && lookup.holdId().equals(seat.activeHoldId())) {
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
                            .addValue("holdId", lookup.holdId())
            );
            nextSeatStatus = "AVAILABLE";
            nextHoldId = null;
        }

        metricsRecorder.incrementPaymentReversed();
        metricsRecorder.logActivity(
                "PAYMENT_REVERSED",
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                lookup.buyerId(),
                lookup.holdId(),
                lookup.attemptId(),
                "Late payment reversed (" + reversalRef + ") after hold expiry on seat " + seat.seatCode(),
                null
        );

        return LiveEventMessage.checkoutUpdated(
                "CHECKOUT_REVERSED",
                lookup.eventId(),
                seat.seatId(),
                seat.seatCode(),
                nextSeatStatus,
                nextHoldId,
                nextBuyerId,
                null,
                lookup.attemptId(),
                "EXPIRED",
                null,
                "Late payment reversed (" + reversalRef + ") — hold expired, no ticket issued",
                properties.replicaId(),
                seat.dbNow()
        );
    }

    private PaymentEvents.PaymentResultEvent parseEvent(String payload) {
        try {
            return objectMapper.readValue(payload, PaymentEvents.PaymentResultEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed PaymentResultEvent payload", e);
        }
    }

    private record AttemptLookup(
            UUID attemptId,
            UUID holdId,
            UUID eventId,
            UUID seatId,
            UUID buyerId,
            long amountCents
    ) {}

    private record SeatLockRow(
            UUID seatId,
            String seatCode,
            String status,
            UUID activeHoldId,
            Instant dbNow
    ) {}

    private record HoldLockRow(
            UUID holdId,
            String status,
            Instant expiresAt
    ) {}
}
