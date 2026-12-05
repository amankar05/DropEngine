package com.dropengine.worker.payment;

import com.dropengine.worker.config.WorkerProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicInteger;

@Service
public class WorkerControlService {

    public static final String LISTENER_ID = "paymentRequestsListener";

    private final NamedParameterJdbcTemplate jdbc;
    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final WorkerProperties properties;
    private final AtomicInteger pausedGauge = new AtomicInteger(0);

    public WorkerControlService(
            NamedParameterJdbcTemplate jdbc,
            KafkaListenerEndpointRegistry listenerRegistry,
            WorkerProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.jdbc = jdbc;
        this.listenerRegistry = listenerRegistry;
        this.properties = properties;
        Gauge.builder("dropengine.worker.paused", pausedGauge, AtomicInteger::get)
                .description("1 when payment worker processing is paused, 0 when active")
                .register(meterRegistry);
        Gauge.builder("dropengine.worker.outbox.unpublished", this, WorkerControlService::countUnpublishedOutbox)
                .description("Number of unpublished worker outbox events")
                .register(meterRegistry);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void syncInitialPauseState() {
        boolean paused = isPaused();
        pausedGauge.set(paused ? 1 : 0);
        if (paused) {
            ensureContainerPaused();
        }
    }

    public boolean isPaused() {
        Boolean paused = jdbc.queryForObject(
                "SELECT paused FROM worker.worker_control WHERE id = 1",
                new MapSqlParameterSource(),
                Boolean.class
        );
        boolean val = Boolean.TRUE.equals(paused);
        pausedGauge.set(val ? 1 : 0);
        return val;
    }

    public boolean isOutboxRelayPaused() {
        Boolean paused = jdbc.queryForObject(
                "SELECT outbox_relay_paused FROM worker.worker_control WHERE id = 1",
                new MapSqlParameterSource(),
                Boolean.class
        );
        return Boolean.TRUE.equals(paused);
    }

    public void setOutboxRelayPaused(boolean paused) {
        jdbc.update("""
                UPDATE worker.worker_control
                SET outbox_relay_paused = :paused,
                    updated_at = clock_timestamp()
                WHERE id = 1
                """,
                new MapSqlParameterSource("paused", paused)
        );
    }

    public void pause() {
        jdbc.update("""
                UPDATE worker.worker_control
                SET paused = TRUE,
                    updated_at = clock_timestamp()
                WHERE id = 1
                """,
                new MapSqlParameterSource()
        );
        pausedGauge.set(1);
        ensureContainerPaused();
    }

    public void resume() {
        jdbc.update("""
                UPDATE worker.worker_control
                SET paused = FALSE,
                    updated_at = clock_timestamp()
                WHERE id = 1
                """,
                new MapSqlParameterSource()
        );
        pausedGauge.set(0);
        MessageListenerContainer container = listenerRegistry.getListenerContainer(LISTENER_ID);
        if (container != null) {
            container.resume();
        }
    }

    public void ensureContainerPaused() {
        MessageListenerContainer container = listenerRegistry.getListenerContainer(LISTENER_ID);
        if (container != null && !container.isPauseRequested()) {
            container.pause();
        }
    }

    public int countUnpublishedOutbox() {
        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM worker.worker_outbox_events WHERE status <> 'PUBLISHED'",
                new MapSqlParameterSource(),
                Integer.class
        );
        return count == null ? 0 : count;
    }

    public int getSimulatedDelayMs() {
        return properties.worker().simulatedDelayMs();
    }
}
