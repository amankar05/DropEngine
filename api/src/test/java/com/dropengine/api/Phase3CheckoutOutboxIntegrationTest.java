package com.dropengine.api;

import com.dropengine.api.checkout.CheckoutDtos;
import com.dropengine.api.checkout.PaymentResultConsumer;
import com.dropengine.api.outbox.OutboxRelay;
import com.dropengine.api.outbox.PaymentEvents;
import com.dropengine.api.reservation.HoldDtos;
import com.dropengine.api.session.BuyerSessionController;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "dropengine.cleanup.enabled=false",
                "dropengine.outbox.poll-interval-ms=100"
        }
)
@Testcontainers
class Phase3CheckoutOutboxIntegrationTest {

    static final UUID SINGLE_SEAT_EVENT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    static final UUID SINGLE_SEAT_ID = UUID.fromString("33333333-3333-3333-3333-333333333331");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @Autowired
    TestRestTemplate rest;

    @Autowired
    NamedParameterJdbcTemplate jdbc;

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    OutboxRelay outboxRelay;

    @Autowired
    PaymentResultConsumer paymentResultConsumer;

    @Autowired
    ObjectMapper objectMapper;

    @BeforeEach
    void cleanDatabase() {
        jdbc.update("DELETE FROM payment_reversals", new MapSqlParameterSource());
        jdbc.update("DELETE FROM tickets", new MapSqlParameterSource());
        jdbc.update("DELETE FROM bookings", new MapSqlParameterSource());
        jdbc.update("DELETE FROM processed_events", new MapSqlParameterSource());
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
    void failedPaymentAllowsRetryWhileHoldActiveAndDuplicateResultReplayProducesOneTicket() throws Exception {
        BuyerSessionController.CreateSessionResponse buyer = createSession("CheckoutBuyer");
        HoldDtos.HoldResponse hold = acquireHold(buyer.sessionToken(), "hold-k1");

        // 1. Start checkout with FAIL mode -> writes outbox event & publishes to Kafka
        ResponseEntity<CheckoutDtos.CheckoutAttemptResponse> failStart =
                startCheckout(hold.holdId(), "FAIL", buyer.sessionToken(), "chk-1");
        assertThat(failStart.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        CheckoutDtos.CheckoutAttemptResponse attempt1 = failStart.getBody();
        assertThat(attempt1).isNotNull();
        assertThat(attempt1.status()).isEqualTo("PENDING");
        assertThat(attempt1.holdExpiresAt()).isEqualTo(hold.expiresAt());

        // Idempotent replay of checkout returns identical attemptId
        ResponseEntity<CheckoutDtos.CheckoutAttemptResponse> replayStart =
                startCheckout(hold.holdId(), "FAIL", buyer.sessionToken(), "chk-1");
        assertThat(replayStart.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replayStart.getBody().attemptId()).isEqualTo(attempt1.attemptId());

        // Different payload with same Idempotency-Key returns 409 Conflict
        ResponseEntity<String> diffPayload =
                startCheckoutRaw(hold.holdId(), "SUCCEED", buyer.sessionToken(), "chk-1");
        assertThat(diffPayload.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Verify outbox published PaymentRequested to Kafka
        try (KafkaConsumer<String, String> reqConsumer = createRequestConsumer()) {
            reqConsumer.subscribe(java.util.List.of("dropengine.payment.requests"));
            PaymentEvents.PaymentRequestedEvent publishedReq = pollForAttemptRequest(reqConsumer, attempt1.attemptId());
            assertThat(publishedReq).isNotNull();
            assertThat(publishedReq.checkoutAttemptId()).isEqualTo(attempt1.attemptId());
        }

        // 2. Deliver FAILED PaymentResult via Kafka -> attempt becomes FAILED, hold stays ACTIVE
        PaymentEvents.PaymentResultEvent failedResult = new PaymentEvents.PaymentResultEvent(
                UUID.randomUUID(), attempt1.attemptId(), hold.holdId(), SINGLE_SEAT_EVENT_ID,
                SINGLE_SEAT_ID, buyer.buyerId(), hold.priceCents(), "FAILED",
                "PAY-FAIL-1", "Simulated card decline", Instant.now()
        );
        kafkaTemplate.send("dropengine.payment.results", attempt1.attemptId().toString(),
                objectMapper.writeValueAsString(failedResult)).get();

        awaitStatus(attempt1.attemptId(), buyer.sessionToken(), "FAILED");

        // 3. Buyer retries checkout while hold is still active -> succeeds
        ResponseEntity<CheckoutDtos.CheckoutAttemptResponse> retryStart =
                startCheckout(hold.holdId(), "SUCCEED", buyer.sessionToken(), "chk-2");
        assertThat(retryStart.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        CheckoutDtos.CheckoutAttemptResponse attempt2 = retryStart.getBody();
        assertThat(attempt2.attemptId()).isNotEqualTo(attempt1.attemptId());

        UUID resultEventId = UUID.randomUUID();
        PaymentEvents.PaymentResultEvent successResult = new PaymentEvents.PaymentResultEvent(
                resultEventId, attempt2.attemptId(), hold.holdId(), SINGLE_SEAT_EVENT_ID,
                SINGLE_SEAT_ID, buyer.buyerId(), hold.priceCents(), "SUCCEEDED",
                "PAY-WIN-1", null, Instant.now()
        );
        String successJson = objectMapper.writeValueAsString(successResult);

        // Deliver TWICE with exact same eventId (simulating duplicate delivery + manual replay)
        kafkaTemplate.send("dropengine.payment.results", attempt2.attemptId().toString(), successJson).get();
        awaitStatus(attempt2.attemptId(), buyer.sessionToken(), "CONFIRMED");

        kafkaTemplate.send("dropengine.payment.results", attempt2.attemptId().toString(), successJson).get();
        Thread.sleep(500);

        CheckoutDtos.CheckoutAttemptResponse confirmed = getAttempt(attempt2.attemptId(), buyer.sessionToken());
        assertThat(confirmed.status()).isEqualTo("CONFIRMED");
        assertThat(confirmed.ticketReference()).startsWith("DRP-");

        Integer bookingCount = jdbc.queryForObject(
                "SELECT COUNT(*) FROM bookings WHERE event_id = :eventId",
                new MapSqlParameterSource("eventId", SINGLE_SEAT_EVENT_ID),
                Integer.class
        );
        Integer ticketCount = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tickets WHERE event_id = :eventId",
                new MapSqlParameterSource("eventId", SINGLE_SEAT_EVENT_ID),
                Integer.class
        );
        assertThat(bookingCount).isEqualTo(1);
        assertThat(ticketCount).isEqualTo(1);

        // Ticket endpoint enforces ownership
        ResponseEntity<CheckoutDtos.TicketResponse> ticketResp = getTicket(confirmed.ticketReference(), buyer.sessionToken());
        assertThat(ticketResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(ticketResp.getBody().ticketReference()).isEqualTo(confirmed.ticketReference());
    }

    @Test
    void latePaymentSuccessAfterHoldExpiryRecordsSimulatedReversalAndIssuesNoTicket() throws Exception {
        BuyerSessionController.CreateSessionResponse buyer = createSession("LateBuyer");
        HoldDtos.HoldResponse hold = acquireHold(buyer.sessionToken(), "late-hold");
        CheckoutDtos.CheckoutAttemptResponse attempt =
                startCheckout(hold.holdId(), "SUCCEED", buyer.sessionToken(), "late-chk").getBody();
        assertThat(attempt).isNotNull();

        // Advance DB hold expiry into the past (while cleanup job is disabled)
        jdbc.update("""
                UPDATE holds
                SET expires_at = clock_timestamp() - INTERVAL '5 seconds'
                WHERE id = :holdId
                """, new MapSqlParameterSource("holdId", hold.holdId()));
        jdbc.update("""
                UPDATE event_seats
                SET hold_expires_at = clock_timestamp() - INTERVAL '5 seconds'
                WHERE id = :seatId
                """, new MapSqlParameterSource("seatId", SINGLE_SEAT_ID));

        // Now deliver SUCCEEDED payment result -> API must NOT confirm booking; must record reversal!
        PaymentEvents.PaymentResultEvent lateSuccess = new PaymentEvents.PaymentResultEvent(
                UUID.randomUUID(), attempt.attemptId(), hold.holdId(), SINGLE_SEAT_EVENT_ID,
                SINGLE_SEAT_ID, buyer.buyerId(), hold.priceCents(), "SUCCEEDED",
                "PAY-LATE-99", null, Instant.now()
        );
        kafkaTemplate.send("dropengine.payment.results", attempt.attemptId().toString(),
                objectMapper.writeValueAsString(lateSuccess)).get();

        // Wait until reversal_recorded becomes true
        long deadline = System.currentTimeMillis() + 10_000;
        CheckoutDtos.CheckoutAttemptResponse settled = null;
        while (System.currentTimeMillis() < deadline) {
            settled = getAttempt(attempt.attemptId(), buyer.sessionToken());
            if (settled.reversalRecorded()) {
                break;
            }
            Thread.sleep(100);
        }

        assertThat(settled).isNotNull();
        assertThat(settled.status()).isEqualTo("EXPIRED");
        assertThat(settled.reversalRecorded()).isTrue();
        assertThat(settled.reversalReference()).startsWith("REV-");
        assertThat(settled.ticketReference()).isNull();

        Integer bookings = jdbc.queryForObject("SELECT COUNT(*) FROM bookings", new MapSqlParameterSource(), Integer.class);
        Integer tickets = jdbc.queryForObject("SELECT COUNT(*) FROM tickets", new MapSqlParameterSource(), Integer.class);
        Integer reversals = jdbc.queryForObject("SELECT COUNT(*) FROM payment_reversals", new MapSqlParameterSource(), Integer.class);
        String seatStatus = jdbc.queryForObject(
                "SELECT status FROM event_seats WHERE id = :seatId",
                new MapSqlParameterSource("seatId", SINGLE_SEAT_ID),
                String.class
        );
        assertThat(bookings).isZero();
        assertThat(tickets).isZero();
        assertThat(reversals).isEqualTo(1);
        assertThat(seatStatus).isEqualTo("AVAILABLE");
    }

    private BuyerSessionController.CreateSessionResponse createSession(String name) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return rest.postForEntity(
                "/api/sessions",
                new HttpEntity<>(new BuyerSessionController.CreateSessionRequest(name, false), headers),
                BuyerSessionController.CreateSessionResponse.class
        ).getBody();
    }

    private HoldDtos.HoldResponse acquireHold(String token, String key) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Buyer-Session", token);
        headers.set("Idempotency-Key", key);
        ResponseEntity<HoldDtos.HoldResponse> resp = rest.postForEntity(
                "/api/events/" + SINGLE_SEAT_EVENT_ID + "/holds",
                new HttpEntity<>(new HoldDtos.CreateHoldRequest(SINGLE_SEAT_ID), headers),
                HoldDtos.HoldResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody();
    }

    private ResponseEntity<CheckoutDtos.CheckoutAttemptResponse> startCheckout(
            UUID holdId, String mode, String token, String key) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Buyer-Session", token);
        headers.set("Idempotency-Key", key);
        return rest.postForEntity(
                "/api/holds/" + holdId + "/checkout",
                new HttpEntity<>(new CheckoutDtos.StartCheckoutRequest(mode), headers),
                CheckoutDtos.CheckoutAttemptResponse.class
        );
    }

    private ResponseEntity<String> startCheckoutRaw(UUID holdId, String mode, String token, String key) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Buyer-Session", token);
        headers.set("Idempotency-Key", key);
        return rest.postForEntity(
                "/api/holds/" + holdId + "/checkout",
                new HttpEntity<>(new CheckoutDtos.StartCheckoutRequest(mode), headers),
                String.class
        );
    }

    private CheckoutDtos.CheckoutAttemptResponse getAttempt(UUID attemptId, String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Buyer-Session", token);
        return rest.exchange(
                "/api/checkout-attempts/" + attemptId,
                HttpMethod.GET,
                new HttpEntity<>(headers),
                CheckoutDtos.CheckoutAttemptResponse.class
        ).getBody();
    }

    private ResponseEntity<CheckoutDtos.TicketResponse> getTicket(String ref, String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Buyer-Session", token);
        return rest.exchange(
                "/api/tickets/" + ref,
                HttpMethod.GET,
                new HttpEntity<>(headers),
                CheckoutDtos.TicketResponse.class
        );
    }

    private void awaitStatus(UUID attemptId, String token, String expectedStatus) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            CheckoutDtos.CheckoutAttemptResponse current = getAttempt(attemptId, token);
            if (expectedStatus.equals(current.status())) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Checkout attempt " + attemptId + " did not reach " + expectedStatus);
    }

    private KafkaConsumer<String, String> createRequestConsumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-req-verifier-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()
        ));
    }

    private PaymentEvents.PaymentRequestedEvent pollForAttemptRequest(
            KafkaConsumer<String, String> consumer, UUID attemptId) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> rec : records) {
                PaymentEvents.PaymentRequestedEvent ev =
                        objectMapper.readValue(rec.value(), PaymentEvents.PaymentRequestedEvent.class);
                if (attemptId.equals(ev.checkoutAttemptId())) {
                    return ev;
                }
            }
        }
        return null;
    }
}
