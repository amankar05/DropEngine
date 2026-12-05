package com.dropengine.api;

import com.dropengine.api.event.EventDtos;
import com.dropengine.api.ops.OpsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "dropengine.demo.target-base-url=http://localhost:0",
                "dropengine.cleanup.enabled=false",
                "dropengine.outbox.enabled=false",
                "spring.kafka.listener.auto-startup=false",
                "spring.kafka.admin.auto-create=false"
        }
)
@ActiveProfiles("demo")
@Testcontainers
class Phase4DemoAndOpsIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    TestRestTemplate rest;

    @Autowired
    NamedParameterJdbcTemplate jdbc;

    @BeforeEach
    void reset() {
        jdbc.update("DELETE FROM load_run_results", new MapSqlParameterSource());
        jdbc.update("DELETE FROM payment_reversals", new MapSqlParameterSource());
        jdbc.update("DELETE FROM tickets", new MapSqlParameterSource());
        jdbc.update("DELETE FROM bookings", new MapSqlParameterSource());
        jdbc.update("DELETE FROM outbox_events", new MapSqlParameterSource());
        jdbc.update("DELETE FROM checkout_attempts", new MapSqlParameterSource());
        jdbc.update("DELETE FROM idempotency_records", new MapSqlParameterSource());
        jdbc.update("DELETE FROM holds", new MapSqlParameterSource());
        jdbc.update("DELETE FROM domain_activity", new MapSqlParameterSource());
        jdbc.update("DELETE FROM request_metrics", new MapSqlParameterSource());
        jdbc.update("DELETE FROM events WHERE is_demo_isolated = TRUE", new MapSqlParameterSource());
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
    void runsFreshDemoAnd100BuyerRaceAndReportsMetricsWithP95() {
        // 1. Create isolated single-seat demo event
        ResponseEntity<EventDtos.EventSummaryDto> freshResp =
                rest.postForEntity("/api/demo/fresh-run", null, EventDtos.EventSummaryDto.class);
        assertThat(freshResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        EventDtos.EventSummaryDto freshEvent = freshResp.getBody();
        assertThat(freshEvent).isNotNull();
        assertThat(freshEvent.demoIsolated()).isTrue();
        assertThat(freshEvent.counts().available()).isEqualTo(1);

        // 2. Run 100-buyer race through real HTTP endpoints
        ResponseEntity<OpsService.LoadRunResultDto> runResp = rest.postForEntity(
                "/api/demo/load-run",
                Map.of("buyers", 100, "eventId", freshEvent.id()),
                OpsService.LoadRunResultDto.class
        );
        assertThat(runResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        OpsService.LoadRunResultDto result = runResp.getBody();
        assertThat(result).isNotNull();
        assertThat(result.attemptedRequests()).isEqualTo(100);
        assertThat(result.successfulHolds()).isEqualTo(1);
        assertThat(result.conflicts()).isEqualTo(99);
        assertThat(result.errors()).isZero();
        assertThat(result.replicaCounts()).isNotEmpty();

        // 3. Re-running on already-held seat fails cleanly with 409 Conflict
        ResponseEntity<String> rerunConflict = rest.postForEntity(
                "/api/demo/load-run",
                Map.of("buyers", 100, "eventId", freshEvent.id()),
                String.class
        );
        assertThat(rerunConflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // 4. Operations overview shows 100 attempts, 99 Booking Conflicts, and valid p95 latency
        ResponseEntity<OpsService.OpsOverviewResponse> opsResp = rest.getForEntity(
                "/api/ops/overview?eventId=" + freshEvent.id(),
                OpsService.OpsOverviewResponse.class
        );
        assertThat(opsResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        OpsService.OpsOverviewResponse ops = opsResp.getBody();
        assertThat(ops).isNotNull();
        assertThat(ops.demoEnabled()).isTrue();
        assertThat(ops.holdMetrics().attemptsTotal()).isEqualTo(100);
        assertThat(ops.holdMetrics().successfulHolds()).isEqualTo(1);
        assertThat(ops.holdMetrics().bookingConflicts()).isEqualTo(99);
        assertThat(ops.holdMetrics().p95Ready()).isTrue();
        assertThat(ops.holdMetrics().p95LatencyMs()).isNotNull();
        assertThat(ops.latestLoadRun()).isNotNull();
        assertThat(ops.latestLoadRun().runId()).isEqualTo(result.runId());
    }
}
