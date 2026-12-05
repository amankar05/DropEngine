package com.dropengine.api.demo;

import com.dropengine.api.checkout.CheckoutDtos;
import com.dropengine.api.common.BadRequestException;
import com.dropengine.api.common.ConflictException;
import com.dropengine.api.common.NotFoundException;
import com.dropengine.api.config.DropEngineProperties;
import com.dropengine.api.config.ReplicaHeaderFilter;
import com.dropengine.api.event.EventDtos;
import com.dropengine.api.event.EventService;
import com.dropengine.api.live.LiveEventBroker;
import com.dropengine.api.live.LiveEventMessage;
import com.dropengine.api.ops.OpsService;
import com.dropengine.api.reservation.HoldDtos;
import com.dropengine.api.session.BuyerSessionController;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.servlet.context.ServletWebServerInitializedEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@Profile("demo")
public class DemoControlService implements OpsService.LoadRunStateProvider {

    private static final Logger log = LoggerFactory.getLogger(DemoControlService.class);
    private static final Set<String> ALLOWED_LOCAL_HOSTS = Set.of(
            "localhost", "127.0.0.1", "::1", "lb", "nginx", "api", "api-1", "api-2", "dropengine-lb"
    );

    private final DropEngineProperties properties;
    private final NamedParameterJdbcTemplate jdbc;
    private final EventService eventService;
    private final OpsService opsService;
    private final LiveEventBroker liveEventBroker;
    private final ObjectMapper objectMapper;
    private final RestClient workerRestClient;
    private volatile URI validatedBaseUri;
    private final AtomicBoolean loadRunActive = new AtomicBoolean(false);

    public DemoControlService(
            DropEngineProperties properties,
            NamedParameterJdbcTemplate jdbc,
            EventService eventService,
            OpsService opsService,
            LiveEventBroker liveEventBroker,
            ObjectMapper objectMapper
    ) {
        this.properties = properties;
        this.jdbc = jdbc;
        this.eventService = eventService;
        this.opsService = opsService;
        this.liveEventBroker = liveEventBroker;
        this.objectMapper = objectMapper;
        this.validatedBaseUri = validateLocalTargetUri(properties.demo().targetBaseUrl());

        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(Duration.ofMillis(1500));
        rf.setReadTimeout(Duration.ofMillis(3000));
        this.workerRestClient = RestClient.builder()
                .baseUrl(properties.worker().baseUrl())
                .requestFactory(rf)
                .build();
    }

    @EventListener
    public void onWebServerInitialized(ServletWebServerInitializedEvent event) {
        if (validatedBaseUri.getPort() == 0) {
            this.validatedBaseUri = URI.create(
                    validatedBaseUri.getScheme() + "://" + validatedBaseUri.getHost() + ":" + event.getWebServer().getPort()
            );
        }
    }

    @Override
    public boolean isLoadRunInProgress() {
        return loadRunActive.get();
    }

    public OpsService.LoadRunResultDto runLoadSimulation(int buyersRequested, UUID requestedEventId) {
        if (!properties.demo().enabled()) {
            throw new ConflictException("DEMO_DISABLED", "Demo load simulation is disabled");
        }
        int maxBuyers = properties.demo().maxBuyers();
        if (buyersRequested < 1 || buyersRequested > maxBuyers) {
            throw new BadRequestException(
                    "INVALID_BUYER_COUNT",
                    "Buyers count must be between 1 and " + maxBuyers
            );
        }
        if (!loadRunActive.compareAndSet(false, true)) {
            throw new ConflictException(
                    "LOAD_RUN_IN_PROGRESS",
                    "Another load simulation is already executing; wait for it to finish"
            );
        }

        try {
            return executeLoadRun(buyersRequested, requestedEventId);
        } finally {
            loadRunActive.set(false);
        }
    }

    private OpsService.LoadRunResultDto executeLoadRun(int buyersRequested, UUID requestedEventId) {
        UUID eventId = requestedEventId != null ? requestedEventId : opsService.resolveActiveDemoEventId();
        if (eventId == null) {
            throw new NotFoundException("DEMO_EVENT_NOT_FOUND", "No active single-seat demo event found");
        }

        List<SeatLookup> seats = jdbc.query("""
                SELECT id, seat_code, status, hold_expires_at
                FROM event_seats
                WHERE event_id = :eventId
                ORDER BY seat_number ASC
                """,
                new MapSqlParameterSource("eventId", eventId),
                (rs, rowNum) -> new SeatLookup(
                        UUID.fromString(rs.getString("id")),
                        rs.getString("seat_code"),
                        rs.getString("status"),
                        rs.getTimestamp("hold_expires_at") == null ? null : rs.getTimestamp("hold_expires_at").toInstant()
                )
        );
        if (seats.isEmpty()) {
            throw new NotFoundException("DEMO_SEAT_NOT_FOUND", "No seat found for event " + eventId);
        }
        SeatLookup targetSeat = seats.getFirst();
        if ("BOOKED".equals(targetSeat.status())
                || ("HELD".equals(targetSeat.status()) && targetSeat.holdExpiresAt() != null
                    && targetSeat.holdExpiresAt().isAfter(Instant.now()))) {
            throw new ConflictException(
                    "DEMO_SEAT_NOT_AVAILABLE",
                    "Demo seat " + targetSeat.seatCode() + " is already " + targetSeat.status()
                            + ". Start a fresh demo run to seed an isolated clean event."
            );
        }

        int concurrency = Math.min(buyersRequested, Math.max(1, properties.demo().maxConcurrency()));
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        Semaphore concurrencyLimiter = new Semaphore(concurrency);
        HttpClient httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        try {
            // 1. Pre-create independent buyer sessions via real API calls
            List<BuyerSessionController.CreateSessionResponse> sessions =
                    Collections.synchronizedList(new ArrayList<>(buyersRequested));
            List<Future<BuyerSessionController.CreateSessionResponse>> sessionFutures = new ArrayList<>(buyersRequested);
            for (int i = 0; i < buyersRequested; i++) {
                final int idx = i + 1;
                sessionFutures.add(pool.submit(() -> {
                    concurrencyLimiter.acquire();
                    try {
                        return createSimulatedBuyerSession(httpClient, idx);
                    } finally {
                        concurrencyLimiter.release();
                    }
                }));
            }
            for (Future<BuyerSessionController.CreateSessionResponse> f : sessionFutures) {
                sessions.add(f.get());
            }

            // 2. Coordinate simultaneous start across bounded concurrency window
            CountDownLatch readyLatch = new CountDownLatch(concurrency);
            CountDownLatch startGate = new CountDownLatch(1);
            ConcurrentHashMap<String, AtomicInteger> replicaCountsMap = new ConcurrentHashMap<>();
            List<Double> latenciesMs = Collections.synchronizedList(new ArrayList<>(buyersRequested));

            long raceStartNs = System.nanoTime();
            List<Future<HoldAttemptOutcome>> holdFutures = new ArrayList<>(buyersRequested);
            for (int i = 0; i < buyersRequested; i++) {
                final BuyerSessionController.CreateSessionResponse buyer = sessions.get(i);
                holdFutures.add(pool.submit(() -> {
                    concurrencyLimiter.acquire();
                    try {
                        readyLatch.countDown();
                        startGate.await();
                        long reqStart = System.nanoTime();
                        HoldAttemptOutcome outcome = sendHoldAttempt(httpClient, eventId, targetSeat.seatId(), buyer);
                        latenciesMs.add((System.nanoTime() - reqStart) / 1_000_000.0);
                        if (outcome.replicaId() != null) {
                            replicaCountsMap.computeIfAbsent(outcome.replicaId(), k -> new AtomicInteger(0))
                                    .incrementAndGet();
                        }
                        return outcome;
                    } finally {
                        concurrencyLimiter.release();
                    }
                }));
            }

            readyLatch.await();
            startGate.countDown();

            int attempted = 0;
            int successfulHolds = 0;
            int conflicts = 0;
            int errors = 0;
            HoldAttemptOutcome winner = null;

            for (Future<HoldAttemptOutcome> f : holdFutures) {
                attempted++;
                HoldAttemptOutcome out = f.get();
                if (out.statusCode() == 201 && out.hold() != null) {
                    successfulHolds++;
                    winner = out;
                } else if (out.statusCode() == 409) {
                    conflicts++;
                } else {
                    errors++;
                }
            }

            // 3. Submit checkout for the single winning buyer and wait for final booking result
            String winnerCheckoutStatus = null;
            String ticketReference = null;
            UUID winnerBuyerId = winner == null ? null : winner.buyer().buyerId();
            int confirmedBookings = 0;

            if (winner != null) {
                CheckoutDtos.CheckoutAttemptResponse started =
                        sendWinnerCheckout(httpClient, winner.hold().holdId(), winner.buyer().sessionToken());
                if (started != null) {
                    OpsService.WorkerStatusDto workerStatus = opsService.fetchWorkerStatus();
                    long waitMs = "PAUSED".equals(workerStatus.status()) ? 1500L : 15000L;
                    CheckoutDtos.CheckoutAttemptResponse settled =
                            pollCheckoutResult(httpClient, started.attemptId(), winner.buyer().sessionToken(), waitMs);
                    winnerCheckoutStatus = settled.status();
                    ticketReference = settled.ticketReference();
                    if ("CONFIRMED".equals(settled.status())) {
                        confirmedBookings = 1;
                    }
                }
            }

            long totalDurationMs = (System.nanoTime() - raceStartNs) / 1_000_000L;
            Double p95Latency = computeP95(latenciesMs);

            // 4. Verify database invariant directly in PostgreSQL
            Integer dbBookingCount = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM bookings WHERE event_id = :eventId",
                    new MapSqlParameterSource("eventId", eventId),
                    Integer.class
            );
            int verifiedDbBookings = dbBookingCount == null ? 0 : dbBookingCount;

            Map<String, Integer> replicaCounts = new ConcurrentHashMap<>();
            replicaCountsMap.forEach((k, v) -> replicaCounts.put(k, v.get()));

            UUID runId = UUID.randomUUID();
            Instant createdAt = jdbc.queryForObject("""
                    INSERT INTO load_run_results (
                        id, event_id, buyers_requested, attempted_requests, successful_holds,
                        conflicts, errors, confirmed_bookings, db_booking_count, winner_buyer_id,
                        winner_checkout_status, ticket_reference, replica_counts, duration_ms,
                        p95_latency_ms, created_at
                    ) VALUES (
                        :id, :eventId, :buyersRequested, :attempted, :successfulHolds,
                        :conflicts, :errors, :confirmedBookings, :dbBookingCount, :winnerBuyerId,
                        :winnerStatus, :ticketRef, :replicaCounts, :durationMs,
                        :p95Latency, clock_timestamp()
                    )
                    RETURNING created_at
                    """,
                    new MapSqlParameterSource()
                            .addValue("id", runId)
                            .addValue("eventId", eventId)
                            .addValue("buyersRequested", buyersRequested)
                            .addValue("attempted", attempted)
                            .addValue("successfulHolds", successfulHolds)
                            .addValue("conflicts", conflicts)
                            .addValue("errors", errors)
                            .addValue("confirmedBookings", confirmedBookings)
                            .addValue("dbBookingCount", verifiedDbBookings)
                            .addValue("winnerBuyerId", winnerBuyerId)
                            .addValue("winnerStatus", winnerCheckoutStatus)
                            .addValue("ticketRef", ticketReference)
                            .addValue("replicaCounts", objectMapper.writeValueAsString(replicaCounts))
                            .addValue("durationMs", totalDurationMs)
                            .addValue("p95Latency", p95Latency),
                    (rs, rowNum) -> rs.getTimestamp("created_at").toInstant()
            );

            return new OpsService.LoadRunResultDto(
                    runId,
                    eventId,
                    buyersRequested,
                    attempted,
                    successfulHolds,
                    conflicts,
                    errors,
                    confirmedBookings,
                    verifiedDbBookings,
                    winnerBuyerId,
                    winnerCheckoutStatus,
                    ticketReference,
                    replicaCounts,
                    totalDurationMs,
                    p95Latency,
                    createdAt
            );
        } catch (ConflictException | BadRequestException | NotFoundException ex) {
            throw ex;
        } catch (Exception ex) {
            log.error("Load simulation failed", ex);
            throw new IllegalStateException("Load simulation failed: " + ex.getMessage(), ex);
        } finally {
            pool.shutdownNow();
        }
    }

    public Map<String, Object> pauseWorker() {
        return workerRestClient.post()
                .uri("/internal/control/pause")
                .retrieve()
                .body(new org.springframework.core.ParameterizedTypeReference<>() {});
    }

    public Map<String, Object> resumeWorker() {
        return workerRestClient.post()
                .uri("/internal/control/resume")
                .retrieve()
                .body(new org.springframework.core.ParameterizedTypeReference<>() {});
    }

    public Map<String, Object> replayLastPayment() {
        return workerRestClient.post()
                .uri("/internal/demo/replay-last-payment")
                .retrieve()
                .body(new org.springframework.core.ParameterizedTypeReference<>() {});
    }

    public EventDtos.EventSummaryDto startFreshDemoRun() {
        Integer existingRuns = jdbc.queryForObject(
                "SELECT COUNT(*) FROM events WHERE event_type = 'SINGLE_SEAT_DEMO'",
                new MapSqlParameterSource(),
                Integer.class
        );
        int seq = (existingRuns == null ? 0 : existingRuns) + 1;
        UUID newEventId = UUID.randomUUID();
        UUID newSeatId = UUID.randomUUID();
        String slug = "single-seat-drop-run-" + seq + "-" + newEventId.toString().substring(0, 6);
        String name = "VIP Backstage Drop — Run #" + seq + " (1 Seat)";

        // Archive previous isolated demo events so dropdown stays clean while keeping history
        jdbc.update("""
                UPDATE events
                SET is_active = FALSE
                WHERE is_demo_isolated = TRUE
                """, new MapSqlParameterSource());

        jdbc.update("""
                INSERT INTO events (id, slug, name, venue, event_type, starts_at, is_demo_isolated, is_active, created_at)
                VALUES (
                    :id, :slug, :name, 'Studio Vault (Isolated Run)', 'SINGLE_SEAT_DEMO',
                    clock_timestamp() + INTERVAL '7 days', TRUE, TRUE, clock_timestamp()
                )
                """,
                new MapSqlParameterSource()
                        .addValue("id", newEventId)
                        .addValue("slug", slug)
                        .addValue("name", name)
        );

        jdbc.update("""
                INSERT INTO event_seats (id, event_id, row_label, seat_number, seat_code, section, price_cents, status)
                VALUES (:seatId, :eventId, 'A', 1, 'A1', 'Backstage Vault', 25000, 'AVAILABLE')
                """,
                new MapSqlParameterSource()
                        .addValue("seatId", newSeatId)
                        .addValue("eventId", newEventId)
        );

        liveEventBroker.notifyAllInstances(LiveEventMessage.seatChanged(
                "DEMO_EVENT_CREATED",
                newEventId,
                newSeatId,
                "A1",
                "AVAILABLE",
                null,
                null,
                null,
                "Created fresh isolated single-seat demo event: " + name,
                properties.replicaId(),
                Instant.now()
        ));

        return eventService.listEvents().stream()
                .filter(e -> e.id().equals(newEventId))
                .findFirst()
                .orElseThrow();
    }

    private BuyerSessionController.CreateSessionResponse createSimulatedBuyerSession(
            HttpClient client, int index) throws Exception {
        String body = objectMapper.writeValueAsString(
                new BuyerSessionController.CreateSessionRequest("SimBuyer-" + index, true));
        HttpRequest req = HttpRequest.newBuilder(validatedBaseUri.resolve("/api/sessions"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 201) {
            throw new IllegalStateException("Session creation failed with status " + resp.statusCode());
        }
        return objectMapper.readValue(resp.body(), BuyerSessionController.CreateSessionResponse.class);
    }

    private HoldAttemptOutcome sendHoldAttempt(
            HttpClient client,
            UUID eventId,
            UUID seatId,
            BuyerSessionController.CreateSessionResponse buyer
    ) {
        try {
            String body = objectMapper.writeValueAsString(new HoldDtos.CreateHoldRequest(seatId));
            HttpRequest req = HttpRequest.newBuilder(validatedBaseUri.resolve("/api/events/" + eventId + "/holds"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .header("X-Buyer-Session", buyer.sessionToken())
                    .header("Idempotency-Key", "load-" + buyer.buyerId() + "-" + UUID.randomUUID())
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            String replica = resp.headers().firstValue(ReplicaHeaderFilter.REPLICA_HEADER).orElse("unknown");
            HoldDtos.HoldResponse hold = resp.statusCode() == 201
                    ? objectMapper.readValue(resp.body(), HoldDtos.HoldResponse.class)
                    : null;
            return new HoldAttemptOutcome(resp.statusCode(), replica, buyer, hold);
        } catch (Exception ex) {
            return new HoldAttemptOutcome(500, "error", buyer, null);
        }
    }

    private CheckoutDtos.CheckoutAttemptResponse sendWinnerCheckout(
            HttpClient client, UUID holdId, String sessionToken) throws Exception {
        String body = objectMapper.writeValueAsString(new CheckoutDtos.StartCheckoutRequest("SUCCEED"));
        HttpRequest req = HttpRequest.newBuilder(validatedBaseUri.resolve("/api/holds/" + holdId + "/checkout"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("X-Buyer-Session", sessionToken)
                .header("Idempotency-Key", "load-chk-" + UUID.randomUUID())
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 201) {
            return null;
        }
        return objectMapper.readValue(resp.body(), CheckoutDtos.CheckoutAttemptResponse.class);
    }

    private CheckoutDtos.CheckoutAttemptResponse pollCheckoutResult(
            HttpClient client, UUID attemptId, String sessionToken, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        CheckoutDtos.CheckoutAttemptResponse latest = null;
        while (System.currentTimeMillis() < deadline) {
            HttpRequest req = HttpRequest.newBuilder(validatedBaseUri.resolve("/api/checkout-attempts/" + attemptId))
                    .timeout(Duration.ofSeconds(5))
                    .header("X-Buyer-Session", sessionToken)
                    .GET()
                    .build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200) {
                latest = objectMapper.readValue(resp.body(), CheckoutDtos.CheckoutAttemptResponse.class);
                if (!"PENDING".equals(latest.status())) {
                    return latest;
                }
            }
            Thread.sleep(100);
        }
        return latest;
    }

    private static URI validateLocalTargetUri(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new IllegalArgumentException("dropengine.demo.target-base-url must not be blank");
        }
        URI uri = URI.create(rawUrl.trim());
        String scheme = uri.getScheme();
        String host = uri.getHost();
        if ((!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))
                || host == null
                || !ALLOWED_LOCAL_HOSTS.contains(host.toLowerCase())) {
            throw new IllegalArgumentException(
                    "Demo load generator targetBaseUrl must target a local DropEngine host, got: " + rawUrl
            );
        }
        return uri;
    }

    private static Double computeP95(List<Double> values) {
        if (values.size() < 20) {
            return null;
        }
        List<Double> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int idx = (int) Math.ceil(0.95 * sorted.size()) - 1;
        double p95 = sorted.get(Math.max(0, Math.min(idx, sorted.size() - 1)));
        return Math.round(p95 * 100.0) / 100.0;
    }

    private record SeatLookup(UUID seatId, String seatCode, String status, Instant holdExpiresAt) {}

    private record HoldAttemptOutcome(
            int statusCode,
            String replicaId,
            BuyerSessionController.CreateSessionResponse buyer,
            HoldDtos.HoldResponse hold
    ) {}
}
