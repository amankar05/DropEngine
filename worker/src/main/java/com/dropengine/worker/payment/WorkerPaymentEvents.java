package com.dropengine.worker.payment;

import java.time.Instant;
import java.util.UUID;

public final class WorkerPaymentEvents {

    private WorkerPaymentEvents() {}

    public record PaymentRequestedEvent(
            UUID eventId,
            UUID checkoutAttemptId,
            UUID holdId,
            UUID eventIdRef,
            UUID seatId,
            String seatCode,
            UUID buyerId,
            long amountCents,
            String paymentMode,
            Instant holdExpiresAt,
            Instant requestedAt
    ) {}

    public record PaymentResultEvent(
            UUID eventId,
            UUID checkoutAttemptId,
            UUID holdId,
            UUID eventIdRef,
            UUID seatId,
            UUID buyerId,
            long amountCents,
            String outcome,
            String paymentReference,
            String failureReason,
            Instant processedAt
    ) {}
}
