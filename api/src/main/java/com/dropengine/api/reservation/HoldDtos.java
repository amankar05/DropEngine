package com.dropengine.api.reservation;

import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.UUID;

public final class HoldDtos {

    private HoldDtos() {}

    public record CreateHoldRequest(@NotNull UUID seatId) {}

    public record HoldResponse(
            UUID holdId,
            UUID eventId,
            UUID seatId,
            String seatCode,
            String section,
            long priceCents,
            UUID buyerId,
            String status,
            Instant expiresAt,
            Instant serverNow
    ) {}
}
