package com.dropengine.api.event;

import com.dropengine.api.common.NotFoundException;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class EventService {

    private final EventRepository eventRepository;
    private final NamedParameterJdbcTemplate jdbc;

    public EventService(EventRepository eventRepository, NamedParameterJdbcTemplate jdbc) {
        this.eventRepository = eventRepository;
        this.jdbc = jdbc;
    }

    @Transactional(readOnly = true)
    public List<EventDtos.EventSummaryDto> listEvents() {
        List<EventEntity> events = eventRepository.findByActiveTrueOrderByCreatedAtAsc();
        return events.stream()
                .map(event -> {
                    EventDtos.SeatCounts counts = fetchSeatCounts(event.getId());
                    return new EventDtos.EventSummaryDto(
                            event.getId(),
                            event.getSlug(),
                            event.getName(),
                            event.getVenue(),
                            event.getEventType(),
                            event.getStartsAt(),
                            event.isDemoIsolated(),
                            counts
                    );
                })
                .toList();
    }

    @Transactional(readOnly = true)
    public EventDtos.EventDetailDto getEventDetail(UUID eventId) {
        EventEntity event = eventRepository.findById(eventId)
                .orElseThrow(() -> new NotFoundException("EVENT_NOT_FOUND", "Event not found: " + eventId));

        String sql = """
                SELECT
                    s.id,
                    s.event_id,
                    s.row_label,
                    s.seat_number,
                    s.seat_code,
                    s.section,
                    s.price_cents,
                    CASE
                        WHEN s.status = 'HELD' AND s.hold_expires_at <= clock_timestamp() THEN 'AVAILABLE'
                        ELSE s.status
                    END AS effective_status,
                    CASE
                        WHEN s.status = 'HELD' AND s.hold_expires_at <= clock_timestamp() THEN NULL
                        ELSE s.active_hold_id
                    END AS effective_hold_id,
                    CASE
                        WHEN s.status = 'HELD' AND s.hold_expires_at <= clock_timestamp() THEN NULL
                        ELSE s.held_by_buyer_id
                    END AS effective_buyer_id,
                    CASE
                        WHEN s.status = 'HELD' AND s.hold_expires_at <= clock_timestamp() THEN NULL
                        ELSE s.hold_expires_at
                    END AS effective_expires_at,
                    clock_timestamp() AS server_now
                FROM event_seats s
                WHERE s.event_id = :eventId
                ORDER BY s.row_label ASC, s.seat_number ASC
                """;

        Instant[] serverNowRef = new Instant[] { Instant.now() };
        List<EventDtos.SeatDto> seats = jdbc.query(
                sql,
                new MapSqlParameterSource("eventId", eventId),
                (rs, rowNum) -> {
                    Timestamp nowTs = rs.getTimestamp("server_now");
                    if (nowTs != null) {
                        serverNowRef[0] = nowTs.toInstant();
                    }
                    String holdIdStr = rs.getString("effective_hold_id");
                    String buyerIdStr = rs.getString("effective_buyer_id");
                    Timestamp expiresTs = rs.getTimestamp("effective_expires_at");
                    return new EventDtos.SeatDto(
                            UUID.fromString(rs.getString("id")),
                            UUID.fromString(rs.getString("event_id")),
                            rs.getString("row_label"),
                            rs.getInt("seat_number"),
                            rs.getString("seat_code"),
                            rs.getString("section"),
                            rs.getLong("price_cents"),
                            rs.getString("effective_status"),
                            holdIdStr == null ? null : UUID.fromString(holdIdStr),
                            buyerIdStr == null ? null : UUID.fromString(buyerIdStr),
                            expiresTs == null ? null : expiresTs.toInstant()
                    );
                }
        );

        int available = 0;
        int held = 0;
        int booked = 0;
        for (EventDtos.SeatDto seat : seats) {
            switch (seat.status()) {
                case "AVAILABLE" -> available++;
                case "HELD" -> held++;
                case "BOOKED" -> booked++;
                default -> {}
            }
        }
        EventDtos.SeatCounts counts = new EventDtos.SeatCounts(seats.size(), available, held, booked);

        return new EventDtos.EventDetailDto(
                event.getId(),
                event.getSlug(),
                event.getName(),
                event.getVenue(),
                event.getEventType(),
                event.getStartsAt(),
                event.isDemoIsolated(),
                serverNowRef[0],
                counts,
                seats
        );
    }

    public EventDtos.SeatCounts fetchSeatCounts(UUID eventId) {
        String sql = """
                SELECT
                    COUNT(*) AS total,
                    COUNT(*) FILTER (
                        WHERE status = 'AVAILABLE'
                           OR (status = 'HELD' AND hold_expires_at <= clock_timestamp())
                    ) AS available,
                    COUNT(*) FILTER (
                        WHERE status = 'HELD' AND hold_expires_at > clock_timestamp()
                    ) AS held,
                    COUNT(*) FILTER (WHERE status = 'BOOKED') AS booked
                FROM event_seats
                WHERE event_id = :eventId
                """;
        return jdbc.queryForObject(
                sql,
                new MapSqlParameterSource("eventId", eventId),
                (rs, rowNum) -> new EventDtos.SeatCounts(
                        rs.getInt("total"),
                        rs.getInt("available"),
                        rs.getInt("held"),
                        rs.getInt("booked")
                )
        );
    }
}
