package com.dropengine.api.checkout;

import java.time.Instant;
import java.util.UUID;

public final class CheckoutDtos {

    private CheckoutDtos() {}

    public record StartCheckoutRequest(String paymentMode) {}

    public record CheckoutAttemptResponse(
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

    public record TicketResponse(
            UUID ticketId,
            UUID bookingId,
            String ticketReference,
            UUID eventId,
            String eventName,
            UUID seatId,
            String seatCode,
            String section,
            long amountCents,
            Instant issuedAt
    ) {}
}
