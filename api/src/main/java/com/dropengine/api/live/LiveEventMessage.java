package com.dropengine.api.live;

import java.time.Instant;
import java.util.UUID;

public record LiveEventMessage(
        String type,
        UUID eventId,
        UUID seatId,
        String seatCode,
        String seatStatus,
        UUID activeHoldId,
        UUID heldByBuyerId,
        Instant holdExpiresAt,
        UUID checkoutAttemptId,
        String checkoutStatus,
        String ticketReference,
        String message,
        String replicaId,
        Instant serverNow
) {
    public static LiveEventMessage seatChanged(
            String type,
            UUID eventId,
            UUID seatId,
            String seatCode,
            String seatStatus,
            UUID activeHoldId,
            UUID heldByBuyerId,
            Instant holdExpiresAt,
            String message,
            String replicaId,
            Instant serverNow
    ) {
        return new LiveEventMessage(
                type,
                eventId,
                seatId,
                seatCode,
                seatStatus,
                activeHoldId,
                heldByBuyerId,
                holdExpiresAt,
                null,
                null,
                null,
                message,
                replicaId,
                serverNow
        );
    }

    public static LiveEventMessage checkoutUpdated(
            String type,
            UUID eventId,
            UUID seatId,
            String seatCode,
            String seatStatus,
            UUID activeHoldId,
            UUID heldByBuyerId,
            Instant holdExpiresAt,
            UUID checkoutAttemptId,
            String checkoutStatus,
            String ticketReference,
            String message,
            String replicaId,
            Instant serverNow
    ) {
        return new LiveEventMessage(
                type,
                eventId,
                seatId,
                seatCode,
                seatStatus,
                activeHoldId,
                heldByBuyerId,
                holdExpiresAt,
                checkoutAttemptId,
                checkoutStatus,
                ticketReference,
                message,
                replicaId,
                serverNow
        );
    }
}
