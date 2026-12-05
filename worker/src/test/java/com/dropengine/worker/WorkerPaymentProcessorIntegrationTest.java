package com.dropengine.worker;

import com.dropengine.worker.control.WorkerControlController;
import com.dropengine.worker.payment.WorkerControlService;
import com.dropengine.worker.payment.WorkerOutboxRelay;
import com.dropengine.worker.payment.WorkerPaymentEvents;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class WorkerPaymentProcessorIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @Test
    void persistsOutcomeAndOutboxInOneTransactionRecoversAfterStopAndDeduplicatesByCheckoutAttemptId() throws Exception {
        // 1. Start worker with outbox relay disabled to simulate stop after DB commit before Kafka publish
        ConfigurableApplicationContext firstCtx = startWorkerContext(false, true);
        UUID attemptId = UUID.randomUUID();
        UUID holdId = UUID.randomUUID();
        UUID eventIdRef = UUID.randomUUID();
        UUID seatId = UUID.randomUUID();
        UUID buyerId = UUID.randomUUID();

        try {
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> kafkaTemplate = firstCtx.getBean(KafkaTemplate.class);
            ObjectMapper objectMapper = firstCtx.getBean(ObjectMapper.class);
            NamedParameterJdbcTemplate jdbc = firstCtx.getBean(NamedParameterJdbcTemplate.class);

            WorkerPaymentEvents.PaymentRequestedEvent req1 = new WorkerPaymentEvents.PaymentRequestedEvent(
                    UUID.randomUUID(), attemptId, holdId, eventIdRef, seatId, "A1",
                    buyerId, 25000, "SUCCEED", Instant.now().plusSeconds(120), Instant.now()
            );
            // Duplicate delivery with different request eventId but SAME checkoutAttemptId
            WorkerPaymentEvents.PaymentRequestedEvent reqDuplicate = new WorkerPaymentEvents.PaymentRequestedEvent(
                    UUID.randomUUID(), attemptId, holdId, eventIdRef, seatId, "A1",
                    buyerId, 25000, "SUCCEED", Instant.now().plusSeconds(120), Instant.now()
            );

            kafkaTemplate.send("dropengine.payment.requests", attemptId.toString(), objectMapper.writeValueAsString(req1)).get();
            kafkaTemplate.send("dropengine.payment.requests", attemptId.toString(), objectMapper.writeValueAsString(reqDuplicate)).get();

            // Wait until payment_executions + worker_outbox_events(PENDING) are committed
            awaitUntil(() -> {
                Integer count = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM worker.payment_executions WHERE checkout_attempt_id = :id",
                        new MapSqlParameterSource("id", attemptId),
                        Integer.class
                );
                return count != null && count == 1;
            }, Duration.ofSeconds(15));

            // Allow time for duplicate message consumption too
            Thread.sleep(500);

            Integer executions = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM worker.payment_executions WHERE checkout_attempt_id = :id",
                    new MapSqlParameterSource("id", attemptId),
                    Integer.class
            );
            Integer pendingOutbox = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM worker.worker_outbox_events WHERE aggregate_id = :id AND status = 'PENDING'",
                    new MapSqlParameterSource("id", attemptId),
                    Integer.class
            );
            assertThat(executions).isEqualTo(1);
            assertThat(pendingOutbox).isEqualTo(1);
        } finally {
            // Stop worker AFTER transaction commit but BEFORE result is published to Kafka
            firstCtx.close();
        }

        // 2. Restart worker with outbox relay enabled; verify result is delivered once
        ConfigurableApplicationContext restartedCtx = startWorkerContext(true, true);
        try (KafkaConsumer<String, String> consumer = createResultConsumer()) {
            consumer.subscribe(List.of("dropengine.payment.results"));
            List<WorkerPaymentEvents.PaymentResultEvent> received = pollResults(
                    consumer, restartedCtx.getBean(ObjectMapper.class), 1, Duration.ofSeconds(15));
            assertThat(received).hasSize(1);
            WorkerPaymentEvents.PaymentResultEvent result = received.getFirst();
            assertThat(result.checkoutAttemptId()).isEqualTo(attemptId);
            assertThat(result.outcome()).isEqualTo("SUCCEEDED");

            NamedParameterJdbcTemplate jdbc = restartedCtx.getBean(NamedParameterJdbcTemplate.class);
            awaitUntil(() -> {
                Integer published = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM worker.worker_outbox_events WHERE aggregate_id = :id AND status = 'PUBLISHED'",
                        new MapSqlParameterSource("id", attemptId),
                        Integer.class
                );
                return published != null && published == 1;
            }, Duration.ofSeconds(10));

            // 3. Replay last payment result -> must reuse exact same eventId
            WorkerOutboxRelay.ReplayResult replay = restartedCtx.getBean(WorkerControlController.class).replayLastPayment();
            assertThat(replay.replayed()).isTrue();
            assertThat(replay.eventId()).isEqualTo(result.eventId());

            List<WorkerPaymentEvents.PaymentResultEvent> replayedMessages = pollResults(
                    consumer, restartedCtx.getBean(ObjectMapper.class), 1, Duration.ofSeconds(10));
            assertThat(replayedMessages).hasSize(1);
            assertThat(replayedMessages.getFirst().eventId()).isEqualTo(result.eventId());

            // 4. Test pause/resume + bounded retries into worker.failed_events
            WorkerControlController control = restartedCtx.getBean(WorkerControlController.class);
            control.pause();
            assertThat(control.getStatus().paused()).isTrue();
            control.resume();
            assertThat(control.getStatus().paused()).isFalse();

            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> kafkaTemplate = restartedCtx.getBean(KafkaTemplate.class);
            ObjectMapper objectMapper = restartedCtx.getBean(ObjectMapper.class);
            UUID transientAttempt = UUID.randomUUID();
            WorkerPaymentEvents.PaymentRequestedEvent poisonEvent = new WorkerPaymentEvents.PaymentRequestedEvent(
                    UUID.randomUUID(), transientAttempt, UUID.randomUUID(), eventIdRef, seatId, "A1",
                    buyerId, 25000, "FAIL_TRANSIENT", Instant.now().plusSeconds(120), Instant.now()
            );
            kafkaTemplate.send("dropengine.payment.requests", transientAttempt.toString(),
                    objectMapper.writeValueAsString(poisonEvent)).get();

            awaitUntil(() -> !control.getFailedEvents().isEmpty(), Duration.ofSeconds(15));
            assertThat(control.getFailedEvents()).anyMatch(f -> transientAttempt.equals(f.checkoutAttemptId()));
        } finally {
            restartedCtx.close();
        }
    }

    private ConfigurableApplicationContext startWorkerContext(boolean outboxEnabled, boolean demoEnabled) {
        return SpringApplication.run(
                DropEngineWorkerApplication.class,
                "--server.port=0",
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                "--dropengine.worker.outbox-enabled=" + outboxEnabled,
                "--dropengine.worker.simulated-delay-ms=10",
                "--dropengine.worker.demo-enabled=" + demoEnabled
        );
    }

    private KafkaConsumer<String, String> createResultConsumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-result-verifier-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()
        ));
    }

    private List<WorkerPaymentEvents.PaymentResultEvent> pollResults(
            KafkaConsumer<String, String> consumer,
            ObjectMapper objectMapper,
            int expectedCount,
            Duration timeout
    ) throws Exception {
        List<WorkerPaymentEvents.PaymentResultEvent> results = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline && results.size() < expectedCount) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                results.add(objectMapper.readValue(record.value(), WorkerPaymentEvents.PaymentResultEvent.class));
            }
        }
        return results;
    }

    private void awaitUntil(Check check, Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (check.ok()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Condition was not satisfied within " + timeout);
    }

    @FunctionalInterface
    interface Check {
        boolean ok();
    }
}
