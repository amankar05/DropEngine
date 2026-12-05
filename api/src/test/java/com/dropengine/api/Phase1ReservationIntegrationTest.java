package com.dropengine.api;

import com.dropengine.api.event.EventDtos;
import com.dropengine.api.reservation.HoldCleanupJob;
import com.dropengine.api.reservation.HoldDtos;
import com.dropengine.api.session.BuyerSessionController;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "dropengine.cleanup.enabled=false",
                "dropengine.outbox.enabled=false",
                "spring.kafka.listener.auto-startup=false",
                "spring.kafka.admin.auto-create=false"
        }
)
@Testcontainers
class Phase1ReservationIntegrationTest {

    static final UUID CONCERT_EVENT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    static final UUID SINGLE_SEAT_EVENT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    static final UUID SINGLE_SEAT_ID = UUID.fromString("33333333-3333-3333-3333-333333333331");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    TestRestTemplate rest;

    @Autowired
    NamedParameterJdbcTemplate jdbc;

    @Autowired
    HoldCleanupJob holdCleanupJob;

    @Autowired
    ObjectMapper objectMapper;

    @BeforeEach
    void resetSeats() {
        jdbc.update("DELETE FROM payment_reversals", new MapSqlParameterSource());
        jdbc.update("DELETE FROM tickets", new MapSqlParameterSource());
        jdbc.update("DELETE FROM bookings", new MapSqlParameterSource());
        jdbc.update("DELETE FROM outbox_events", new MapSqlParameterSource());
        jdbc.update("DELETE FROM checkout_attempts", new MapSqlParameterSource());
        jdbc.update("DELETE FROM idempotency_records", new MapSqlParameterSource());
        jdbc.update("DELETE FROM holds", new MapSqlParameterSource());
        jdbc.update("DELETE FROM domain_activity", new MapSqlParameterSource());
        jdbc.update("DELETE FROM request_metrics", new MapSqlParameterSource());
        jdbc.update("""
                UPDATE event_seats
                SET status = 'AVAILABLE',
                    active_hold_id = NULL,
                    held_by_buyer_id = NULL,
                    hold_expires_at = NULL,
                    version = 0
                """, new MapSqlParameterSource());
    }

    @Test
    void seedsConcertAndSingleSeatEvents() {
        ResponseEntity<EventDtos.EventDetailDto> concertResp =
                rest.getForEntity("/api/events/" + CONCERT_EVENT_ID, EventDtos.EventDetailDto.class);
        assertThat(concertResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(concertResp.getBody()).isNotNull();
        assertThat(concertResp.getBody().seats()).hasSize(48);
        assertThat(concertResp.getBody().counts().available()).isEqualTo(48);

        ResponseEntity<EventDtos.EventDetailDto> singleResp =
                rest.getForEntity("/api/events/" + SINGLE_SEAT_EVENT_ID, EventDtos.EventDetailDto.class);
        assertThat(singleResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(singleResp.getBody()).isNotNull();
        assertThat(singleResp.getBody().seats()).hasSize(1);
        assertThat(singleResp.getBody().seats().getFirst().seatCode()).isEqualTo("A1");
    }

    @Test
    void concurrentBuyersCompetingForSameSeatProduceExactlyOneHold() throws Exception {
        int buyerCount = 24;
        List<BuyerSessionController.CreateSessionResponse> buyers = new ArrayList<>();
        for (int i = 0; i < buyerCount; i++) {
            buyers.add(createSession("Buyer-" + i));
        }

        CountDownLatch gate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(buyerCount);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>();
        for (int i = 0; i < buyerCount; i++) {
            final BuyerSessionController.CreateSessionResponse buyer = buyers.get(i);
            final String idemKey = "race-" + i;
            futures.add(pool.submit((Callable<ResponseEntity<String>>) () -> {
                gate.await();
                return sendHoldRequest(SINGLE_SEAT_EVENT_ID, SINGLE_SEAT_ID, buyer.sessionToken(), idemKey);
            }));
        }

        gate.countDown();
        int successes = 0;
        int conflicts = 0;
        for (Future<ResponseEntity<String>> f : futures) {
            ResponseEntity<String> resp = f.get();
            if (resp.getStatusCode() == HttpStatus.CREATED) {
                successes++;
            } else if (resp.getStatusCode() == HttpStatus.CONFLICT) {
                conflicts++;
            }
        }
        pool.shutdown();

        assertThat(successes).isEqualTo(1);
        assertThat(conflicts).isEqualTo(buyerCount - 1);

        Integer activeHolds = jdbc.queryForObject(
                "SELECT COUNT(*) FROM holds WHERE seat_id = :seatId AND status = 'ACTIVE'",
                new MapSqlParameterSource("seatId", SINGLE_SEAT_ID),
                Integer.class
        );
        assertThat(activeHolds).isEqualTo(1);
    }

    @Test
    void expiredHoldIsReclaimableEvenWithCleanupDisabledAndDelayedCleanupDoesNotTouchNewHold() throws Exception {
        BuyerSessionController.CreateSessionResponse buyer1 = createSession("Buyer-1");
        BuyerSessionController.CreateSessionResponse buyer2 = createSession("Buyer-2");

        ResponseEntity<String> firstResp = sendHoldRequest(
                SINGLE_SEAT_EVENT_ID, SINGLE_SEAT_ID, buyer1.sessionToken(), "hold-b1");
        assertThat(firstResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        HoldDtos.HoldResponse hold1 = objectMapper.readValue(firstResp.getBody(), HoldDtos.HoldResponse.class);

        // Simulate passage of DB time past expiry while cleanup is disabled
        jdbc.update("""
                UPDATE event_seats
                SET hold_expires_at = clock_timestamp() - INTERVAL '5 seconds'
                WHERE id = :seatId
                """, new MapSqlParameterSource("seatId", SINGLE_SEAT_ID));
        jdbc.update("""
                UPDATE holds
                SET expires_at = clock_timestamp() - INTERVAL '5 seconds'
                WHERE id = :holdId
                """, new MapSqlParameterSource("holdId", hold1.holdId()));

        // Read endpoint also reflects reclaimable AVAILABLE state using DB clock_timestamp()
        EventDtos.EventDetailDto detailBeforeReclaim =
                rest.getForObject("/api/events/" + SINGLE_SEAT_EVENT_ID, EventDtos.EventDetailDto.class);
        assertThat(detailBeforeReclaim.seats().getFirst().status()).isEqualTo("AVAILABLE");

        // Buyer 2 reclaims the expired seat cleanly without cleanup having run
        ResponseEntity<String> secondResp = sendHoldRequest(
                SINGLE_SEAT_EVENT_ID, SINGLE_SEAT_ID, buyer2.sessionToken(), "hold-b2");
        assertThat(secondResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        HoldDtos.HoldResponse hold2 = objectMapper.readValue(secondResp.getBody(), HoldDtos.HoldResponse.class);
        assertThat(hold2.holdId()).isNotEqualTo(hold1.holdId());
        assertThat(hold2.buyerId()).isEqualTo(buyer2.buyerId());

        // Delayed cleanup that had observed hold1 MUST NOT release hold2
        boolean releasedOld = holdCleanupJob.releaseObservedHold(
                hold1.holdId(), SINGLE_SEAT_EVENT_ID, SINGLE_SEAT_ID, buyer1.buyerId());
        assertThat(releasedOld).isFalse();

        String seatStatus = jdbc.queryForObject(
                "SELECT status FROM event_seats WHERE id = :seatId",
                new MapSqlParameterSource("seatId", SINGLE_SEAT_ID),
                String.class
        );
        UUID currentActiveHold = jdbc.queryForObject(
                "SELECT active_hold_id FROM event_seats WHERE id = :seatId",
                new MapSqlParameterSource("seatId", SINGLE_SEAT_ID),
                UUID.class
        );
        assertThat(seatStatus).isEqualTo("HELD");
        assertThat(currentActiveHold).isEqualTo(hold2.holdId());
    }

    @Test
    void idempotencyReplayDifferentPayloadAndConcurrentReplaysWorkCorrectly() throws Exception {
        EventDtos.EventDetailDto concert =
                rest.getForObject("/api/events/" + CONCERT_EVENT_ID, EventDtos.EventDetailDto.class);
        UUID seatA1 = concert.seats().get(0).id();
        UUID seatA2 = concert.seats().get(1).id();

        BuyerSessionController.CreateSessionResponse buyer1 = createSession("IdemBuyer-1");
        BuyerSessionController.CreateSessionResponse buyer2 = createSession("IdemBuyer-2");

        // Missing Idempotency-Key -> 400
        ResponseEntity<String> missingKey = sendHoldRequest(CONCERT_EVENT_ID, seatA1, buyer1.sessionToken(), null);
        assertThat(missingKey.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        // Concurrent replay with same key + same payload -> all return 201 and the same holdId
        int threads = 8;
        CountDownLatch gate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                gate.await();
                return sendHoldRequest(CONCERT_EVENT_ID, seatA1, buyer1.sessionToken(), "shared-idem-key");
            }));
        }
        gate.countDown();

        Set<UUID> returnedHoldIds = new HashSet<>();
        for (Future<ResponseEntity<String>> f : futures) {
            ResponseEntity<String> r = f.get();
            assertThat(r.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            HoldDtos.HoldResponse body = objectMapper.readValue(r.getBody(), HoldDtos.HoldResponse.class);
            returnedHoldIds.add(body.holdId());
        }
        pool.shutdown();
        assertThat(returnedHoldIds).hasSize(1);

        // Reusing the same key with a different seat payload -> 409 Conflict
        ResponseEntity<String> differentPayload =
                sendHoldRequest(CONCERT_EVENT_ID, seatA2, buyer1.sessionToken(), "shared-idem-key");
        assertThat(differentPayload.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Different buyer using the same Idempotency-Key string -> independent (succeeds on seatA2)
        ResponseEntity<String> otherBuyerSameKey =
                sendHoldRequest(CONCERT_EVENT_ID, seatA2, buyer2.sessionToken(), "shared-idem-key");
        assertThat(otherBuyerSameKey.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        // Ownership enforcement: buyer2 cannot get or release buyer1's hold
        UUID hold1Id = returnedHoldIds.iterator().next();
        HttpHeaders buyer2Headers = new HttpHeaders();
        buyer2Headers.set("X-Buyer-Session", buyer2.sessionToken());
        ResponseEntity<String> forbiddenGet = rest.exchange(
                "/api/holds/" + hold1Id, HttpMethod.GET, new HttpEntity<>(buyer2Headers), String.class);
        assertThat(forbiddenGet.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }

    private BuyerSessionController.CreateSessionResponse createSession(String name) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<BuyerSessionController.CreateSessionRequest> req =
                new HttpEntity<>(new BuyerSessionController.CreateSessionRequest(name, false), headers);
        ResponseEntity<BuyerSessionController.CreateSessionResponse> resp =
                rest.postForEntity("/api/sessions", req, BuyerSessionController.CreateSessionResponse.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody();
    }

    private ResponseEntity<String> sendHoldRequest(UUID eventId, UUID seatId, String token, String idemKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            headers.set("X-Buyer-Session", token);
        }
        if (idemKey != null) {
            headers.set("Idempotency-Key", idemKey);
        }
        HttpEntity<HoldDtos.CreateHoldRequest> entity =
                new HttpEntity<>(new HoldDtos.CreateHoldRequest(seatId), headers);
        return rest.postForEntity("/api/events/" + eventId + "/holds", entity, String.class);
    }
}
