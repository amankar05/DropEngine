package com.dropengine.api.event;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class EventDtos {

    private EventDtos() {}

    public record SeatCounts(
            int total,
            int available,
            int held,
            int booked
    ) {}

    public record EventSummaryDto(
            UUID id,
            String slug,
            String name,
            String venue,
            String eventType,
            Instant startsAt,
            boolean demoIsolated,
            SeatCounts counts
    ) {}

    public record SeatDto(
            UUID id,
            UUID eventId,
            String rowLabel,
            int seatNumber,
            String seatCode,
            String section,
            long priceCents,
            String status,
            UUID activeHoldId,
            UUID heldByBuyerId,
            Instant holdExpiresAt
    ) {}

    public record EventDetailDto(
            UUID id,
            String slug,
            String name,
            String venue,
            String eventType,
            Instant startsAt,
            boolean demoIsolated,
            Instant serverNow,
            SeatCounts counts,
            List<SeatDto> seats
    ) {}
}
