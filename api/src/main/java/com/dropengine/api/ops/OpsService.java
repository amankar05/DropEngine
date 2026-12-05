package com.dropengine.api.ops;

import com.dropengine.api.config.DropEngineProperties;
import com.dropengine.api.event.EventDtos;
import com.dropengine.api.event.EventService;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class OpsService {

    private static final int P95_MIN_SAMPLES = 20;

    private final NamedParameterJdbcTemplate jdbc;
    private final EventService eventService;
    private final DropEngineProperties properties;
    private final ObjectMapper objectMapper;
    private final RestClient workerRestClient;
    private final ObjectProvider<LoadRunStateProvider> loadRunStateProvider;

    public OpsService(
            NamedParameterJdbcTemplate jdbc,
            EventService eventService,
            DropEngineProperties properties,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            ObjectProvider<LoadRunStateProvider> loadRunStateProvider
    ) {
        this.jdbc = jdbc;
        this.eventService = eventService;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.loadRunStateProvider = loadRunStateProvider;

        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(Duration.ofMillis(1200));
        rf.setReadTimeout(Duration.ofMillis(1500));
        this.workerRestClient = RestClient.builder()
                .baseUrl(properties.worker().baseUrl())
                .requestFactory(rf)
                .build();

        Gauge.builder("dropengine.outbox.unpublished", this, OpsService::countApiUnpublishedOutbox)
                .description("API outbox events not yet published to Kafka")
                .register(meterRegistry);
        Gauge.builder("dropengine.checkouts.pending", this, OpsService::countPendingCheckouts)
                .description("Pending checkout attempts awaiting payment result")
                .register(meterRegistry);
    }

    public OpsOverviewResponse getOverview(UUID requestedEventId) {
        UUID activeDemoEventId = resolveActiveDemoEventId();
        UUID targetEventId = requestedEventId != null ? requestedEventId : activeDemoEventId;

        Instant serverNow = jdbc.queryForObject(
                "SELECT clock_timestamp()",
                new MapSqlParameterSource(),
                (rs, rowNum) -> rs.getTimestamp(1).toInstant()
        );

        EventDtos.SeatCounts seatTotals = targetEventId != null
                ? eventService.fetchSeatCounts(targetEventId)
                : new EventDtos.SeatCounts(0, 0, 0, 0);

        HoldMetricsDto holdMetrics = queryHoldMetrics();
        PipelineCounts pipelineCounts = queryPipelineCounts();
        WorkerStatusDto workerStatus = fetchWorkerStatus();

        CheckoutPipelineDto checkoutPipeline = new CheckoutPipelineDto(
                pipelineCounts.pendingCheckouts(),
                pipelineCounts.confirmedBookings(),
                pipelineCounts.failedPayments(),
                pipelineCounts.reversedPayments(),
                pipelineCounts.apiUnpublishedOutbox(),
                workerStatus.unpublishedOutboxCount(),
                workerStatus.status(),
                workerStatus.processedPayments(),
                workerStatus.deduplicatedRequests(),
                workerStatus.replayedResults(),
                workerStatus.lastResultEventId()
        );

        List<DomainActivityDto> recentActivity = queryRecentActivity(30);
        List<DomainActivityDto> recentKeyOutcomes = queryRecentKeyOutcomes(15);
        List<FailedEventDto> failedEvents = collectFailedEvents();
        LoadRunResultDto latestLoadRun = queryLatestLoadRun();

        LoadRunStateProvider stateProvider = loadRunStateProvider.getIfAvailable();
        boolean loadRunInProgress = stateProvider != null && stateProvider.isLoadRunInProgress();

        return new OpsOverviewResponse(
                properties.demo().enabled(),
                properties.replicaId(),
                activeDemoEventId,
                serverNow,
                seatTotals,
                holdMetrics,
                checkoutPipeline,
                recentActivity,
                recentKeyOutcomes,
                failedEvents,
                latestLoadRun,
                loadRunInProgress
        );
    }

    public UUID resolveActiveDemoEventId() {
        List<UUID> ids = jdbc.query("""
                SELECT id
                FROM events
                WHERE event_type = 'SINGLE_SEAT_DEMO'
                  AND is_active = TRUE
                ORDER BY is_demo_isolated DESC, created_at DESC
                LIMIT 1
                """,
                (rs, rowNum) -> UUID.fromString(rs.getString("id"))
        );
        return ids.isEmpty() ? null : ids.getFirst();
    }

    private HoldMetricsDto queryHoldMetrics() {
        return jdbc.queryForObject("""
                WITH recent AS (
                    SELECT outcome, latency_ms, db_update_ms, created_at
                    FROM request_metrics
                    WHERE operation = 'CREATE_HOLD'
                )
                SELECT
                    COUNT(*) AS attempts_total,
                    COUNT(*) FILTER (WHERE outcome = 'SUCCEEDED') AS successful_holds,
                    COUNT(*) FILTER (WHERE outcome = 'CONFLICT') AS booking_conflicts,
                    COUNT(*) FILTER (WHERE created_at >= clock_timestamp() - INTERVAL '10 seconds') AS attempts_last_10s,
                    AVG(latency_ms) AS avg_latency_ms,
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_latency_ms,
                    AVG(db_update_ms) AS db_update_avg_ms,
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY db_update_ms) AS db_update_p95_ms
                FROM recent
                """,
                new MapSqlParameterSource(),
                (rs, rowNum) -> {
                    long total = rs.getLong("attempts_total");
                    long succeeded = rs.getLong("successful_holds");
                    long conflicts = rs.getLong("booking_conflicts");
                    long last10s = rs.getLong("attempts_last_10s");
                    Double avgMs = toNullableDouble(rs.getObject("avg_latency_ms"));
                    Double p95Ms = toNullableDouble(rs.getObject("p95_latency_ms"));
                    Double dbAvgMs = toNullableDouble(rs.getObject("db_update_avg_ms"));
                    Double dbP95Ms = toNullableDouble(rs.getObject("db_update_p95_ms"));
                    boolean p95Ready = total >= P95_MIN_SAMPLES;

                    long expirations = countExpirations();
                    return new HoldMetricsDto(
                            total,
                            succeeded,
                            conflicts,
                            expirations,
                            last10s / 10.0,
                            total,
                            round2(avgMs),
                            p95Ready ? round2(p95Ms) : null,
                            p95Ready,
                            round2(dbAvgMs),
                            p95Ready ? round2(dbP95Ms) : null
                    );
                }
        );
    }

    private long countExpirations() {
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM domain_activity WHERE activity_type = 'HOLD_EXPIRED'",
                new MapSqlParameterSource(),
                Long.class
        );
        return count == null ? 0L : count;
    }

    private PipelineCounts queryPipelineCounts() {
        return jdbc.queryForObject("""
                SELECT
                    (SELECT COUNT(*) FROM checkout_attempts WHERE status = 'PENDING') AS pending_checkouts,
                    (SELECT COUNT(*) FROM bookings) AS confirmed_bookings,
                    (SELECT COUNT(*) FROM checkout_attempts WHERE status = 'FAILED') AS failed_payments,
                    (SELECT COUNT(*) FROM payment_reversals) AS reversed_payments,
                    (SELECT COUNT(*) FROM outbox_events WHERE status <> 'PUBLISHED') AS api_unpublished_outbox
                """,
                new MapSqlParameterSource(),
                (rs, rowNum) -> new PipelineCounts(
                        rs.getLong("pending_checkouts"),
                        rs.getLong("confirmed_bookings"),
                        rs.getLong("failed_payments"),
                        rs.getLong("reversed_payments"),
                        rs.getLong("api_unpublished_outbox")
                )
        );
    }

    private int countApiUnpublishedOutbox() {
        Integer c = jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE status <> 'PUBLISHED'",
                new MapSqlParameterSource(),
                Integer.class
        );
        return c == null ? 0 : c;
    }

    private int countPendingCheckouts() {
        Integer c = jdbc.queryForObject(
                "SELECT COUNT(*) FROM checkout_attempts WHERE status = 'PENDING'",
                new MapSqlParameterSource(),
                Integer.class
        );
        return c == null ? 0 : c;
    }

    public WorkerStatusDto fetchWorkerStatus() {
        try {
            WorkerInternalStatus resp = workerRestClient.get()
                    .uri("/internal/status")
                    .retrieve()
                    .body(WorkerInternalStatus.class);
            if (resp == null) {
                return WorkerStatusDto.unreachable();
            }
            return new WorkerStatusDto(
                    resp.paused() ? "PAUSED" : "ACTIVE",
                    resp.unpublishedOutboxCount(),
                    resp.processedPayments(),
                    resp.deduplicatedRequests(),
                    resp.replayedResults(),
                    resp.lastResultEventId()
            );
        } catch (Exception ex) {
            return WorkerStatusDto.unreachable();
        }
    }

    private List<DomainActivityDto> queryRecentActivity(int limit) {
        return jdbc.query("""
                SELECT id, activity_type, event_id, seat_code, buyer_id, hold_id,
                       checkout_attempt_id, replica_id, message, created_at
                FROM domain_activity
                ORDER BY id DESC
                LIMIT :limit
                """,
                new MapSqlParameterSource("limit", limit),
                (rs, rowNum) -> mapActivity(rs)
        );
    }

    private List<DomainActivityDto> queryRecentKeyOutcomes(int limit) {
        return jdbc.query("""
                SELECT id, activity_type, event_id, seat_code, buyer_id, hold_id,
                       checkout_attempt_id, replica_id, message, created_at
                FROM domain_activity
                WHERE activity_type IN (
                    'BOOKING_CONFIRMED', 'PAYMENT_FAILED', 'PAYMENT_REVERSED',
                    'PAYMENT_DEDUPLICATED', 'HOLD_EXPIRED', 'HOLD_CREATED', 'CHECKOUT_STARTED'
                )
                ORDER BY id DESC
                LIMIT :limit
                """,
                new MapSqlParameterSource("limit", limit),
                (rs, rowNum) -> mapActivity(rs)
        );
    }

    private static DomainActivityDto mapActivity(java.sql.ResultSet rs) throws java.sql.SQLException {
        return new DomainActivityDto(
                rs.getLong("id"),
                rs.getString("activity_type"),
                toUuid(rs.getString("event_id")),
                rs.getString("seat_code"),
                toUuid(rs.getString("buyer_id")),
                toUuid(rs.getString("hold_id")),
                toUuid(rs.getString("checkout_attempt_id")),
                rs.getString("replica_id"),
                rs.getString("message"),
                rs.getTimestamp("created_at").toInstant()
        );
    }

    private List<FailedEventDto> collectFailedEvents() {
        List<FailedEventDto> items = new ArrayList<>();
        items.addAll(jdbc.query("""
                SELECT id, event_id, topic, event_type, attempts, error_message, status, last_failed_at
                FROM failed_events
                ORDER BY last_failed_at DESC
                LIMIT 15
                """,
                (rs, rowNum) -> new FailedEventDto(
                        UUID.fromString(rs.getString("id")),
                        "API",
                        toUuid(rs.getString("event_id")),
                        rs.getString("topic"),
                        rs.getString("event_type"),
                        rs.getInt("attempts"),
                        rs.getString("error_message"),
                        rs.getString("status"),
                        rs.getTimestamp("last_failed_at").toInstant()
                )
        ));

        try {
            List<WorkerFailedEvent> workerFailed = workerRestClient.get()
                    .uri("/internal/failed-events")
                    .retrieve()
                    .body(new org.springframework.core.ParameterizedTypeReference<List<WorkerFailedEvent>>() {});
            if (workerFailed != null) {
                for (WorkerFailedEvent wf : workerFailed) {
                    items.add(new FailedEventDto(
                            wf.id(),
                            "WORKER",
                            wf.eventId(),
                            wf.topic(),
                            wf.eventType(),
                            wf.attempts(),
                            wf.errorMessage(),
                            wf.status(),
                            wf.lastFailedAt()
                    ));
                }
            }
        } catch (Exception ignored) {
            // worker may be temporarily unavailable
        }
        items.sort((a, b) -> b.lastFailedAt().compareTo(a.lastFailedAt()));
        return items;
    }

    private LoadRunResultDto queryLatestLoadRun() {
        List<LoadRunResultDto> rows = jdbc.query("""
                SELECT id, event_id, buyers_requested, attempted_requests, successful_holds,
                       conflicts, errors, confirmed_bookings, db_booking_count, winner_buyer_id,
                       winner_checkout_status, ticket_reference, replica_counts, duration_ms,
                       p95_latency_ms, created_at
                FROM load_run_results
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (rs, rowNum) -> new LoadRunResultDto(
                        UUID.fromString(rs.getString("id")),
                        UUID.fromString(rs.getString("event_id")),
                        rs.getInt("buyers_requested"),
                        rs.getInt("attempted_requests"),
                        rs.getInt("successful_holds"),
                        rs.getInt("conflicts"),
                        rs.getInt("errors"),
                        rs.getInt("confirmed_bookings"),
                        rs.getInt("db_booking_count"),
                        toUuid(rs.getString("winner_buyer_id")),
                        rs.getString("winner_checkout_status"),
                        rs.getString("ticket_reference"),
                        parseReplicaCounts(rs.getString("replica_counts")),
                        rs.getLong("duration_ms"),
                        toNullableDouble(rs.getObject("p95_latency_ms")),
                        rs.getTimestamp("created_at").toInstant()
                )
        );
        return rows.isEmpty() ? null : rows.getFirst();
    }

    private Map<String, Integer> parseReplicaCounts(String json) {
        if (json == null || json.isBlank()) {
            return Collections.emptyMap();
        }
        try {
            return objectMapper.readValue(json, new TypeReference<>() {});
        } catch (Exception ex) {
            return Collections.emptyMap();
        }
    }

    private static UUID toUuid(String raw) {
        return raw == null ? null : UUID.fromString(raw);
    }

    private static Double toNullableDouble(Object obj) {
        return obj == null ? null : ((Number) obj).doubleValue();
    }

    private static Double round2(Double val) {
        return val == null ? null : Math.round(val * 100.0) / 100.0;
    }

    public interface LoadRunStateProvider {
        boolean isLoadRunInProgress();
    }

    public record OpsOverviewResponse(
            boolean demoEnabled,
            String replicaId,
            UUID activeDemoEventId,
            Instant serverNow,
            EventDtos.SeatCounts seatTotals,
            HoldMetricsDto holdMetrics,
            CheckoutPipelineDto checkoutPipeline,
            List<DomainActivityDto> recentActivity,
            List<DomainActivityDto> recentKeyOutcomes,
            List<FailedEventDto> failedEvents,
            LoadRunResultDto latestLoadRun,
            boolean loadRunInProgress
    ) {}

    public record HoldMetricsDto(
            long attemptsTotal,
            long successfulHolds,
            long bookingConflicts,
            long holdExpirations,
            double attemptRatePerSecond,
            long sampleCount,
            Double avgLatencyMs,
            Double p95LatencyMs,
            boolean p95Ready,
            Double dbUpdateAvgMs,
            Double dbUpdateP95Ms
    ) {}

    public record CheckoutPipelineDto(
            long pendingCheckouts,
            long confirmedBookings,
            long failedPayments,
            long reversedPayments,
            long apiUnpublishedOutbox,
            long workerUnpublishedOutbox,
            String workerStatus,
            long workerProcessedPayments,
            long workerDeduplicatedRequests,
            long workerReplayedResults,
            UUID lastResultEventId
    ) {}

    public record DomainActivityDto(
            long id,
            String activityType,
            UUID eventId,
            String seatCode,
            UUID buyerId,
            UUID holdId,
            UUID checkoutAttemptId,
            String replicaId,
            String message,
            Instant createdAt
    ) {}

    public record FailedEventDto(
            UUID id,
            String source,
            UUID eventId,
            String topic,
            String eventType,
            int attempts,
            String errorMessage,
            String status,
            Instant lastFailedAt
    ) {}

    public record LoadRunResultDto(
            UUID runId,
            UUID eventId,
            int buyersRequested,
            int attemptedRequests,
            int successfulHolds,
            int conflicts,
            int errors,
            int confirmedBookings,
            int dbBookingCount,
            UUID winnerBuyerId,
            String winnerCheckoutStatus,
            String ticketReference,
            Map<String, Integer> replicaCounts,
            long durationMs,
            Double p95LatencyMs,
            Instant createdAt
    ) {}

    public record WorkerStatusDto(
            String status,
            int unpublishedOutboxCount,
            int processedPayments,
            long deduplicatedRequests,
            long replayedResults,
            UUID lastResultEventId
    ) {
        static WorkerStatusDto unreachable() {
            return new WorkerStatusDto("UNREACHABLE", 0, 0, 0, 0, null);
        }
    }

    private record PipelineCounts(
            long pendingCheckouts,
            long confirmedBookings,
            long failedPayments,
            long reversedPayments,
            long apiUnpublishedOutbox
    ) {}

    private record WorkerInternalStatus(
            String instanceId,
            boolean paused,
            boolean outboxRelayPaused,
            int unpublishedOutboxCount,
            int processedPayments,
            long deduplicatedRequests,
            long replayedResults,
            int failedEventCount,
            UUID lastResultEventId
    ) {}

    private record WorkerFailedEvent(
            UUID id,
            UUID eventId,
            UUID checkoutAttemptId,
            String topic,
            String eventType,
            int attempts,
            String errorMessage,
            String status,
            Instant lastFailedAt
    ) {}
}
