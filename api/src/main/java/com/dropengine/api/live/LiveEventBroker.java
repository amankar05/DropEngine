package com.dropengine.api.live;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class LiveEventBroker {

    public static final String PG_CHANNEL = "dropengine_live_events";
    private static final Logger log = LoggerFactory.getLogger(LiveEventBroker.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final ObjectProvider<JdbcConnectionDetails> connectionDetailsProvider;
    private final List<EmitterSubscription> subscriptions = new CopyOnWriteArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(true);

    private Thread listenerThread;

    public LiveEventBroker(
            NamedParameterJdbcTemplate jdbc,
            ObjectMapper objectMapper,
            ObjectProvider<JdbcConnectionDetails> connectionDetailsProvider
    ) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
        this.connectionDetailsProvider = connectionDetailsProvider;
    }

    @PostConstruct
    public void startPgListener() {
        JdbcConnectionDetails details = connectionDetailsProvider.getIfAvailable();
        if (details == null) {
            return;
        }
        listenerThread = new Thread(() -> listenLoop(details), "dropengine-pg-notify-listener");
        listenerThread.setDaemon(true);
        listenerThread.start();
    }

    @PreDestroy
    public void stopPgListener() {
        running.set(false);
        if (listenerThread != null) {
            listenerThread.interrupt();
        }
        for (EmitterSubscription sub : subscriptions) {
            sub.emitter().complete();
        }
        subscriptions.clear();
    }

    public SseEmitter subscribe(UUID eventFilter) {
        SseEmitter emitter = new SseEmitter(0L);
        EmitterSubscription sub = new EmitterSubscription(emitter, eventFilter);
        subscriptions.add(sub);

        emitter.onCompletion(() -> subscriptions.remove(sub));
        emitter.onTimeout(() -> {
            subscriptions.remove(sub);
            emitter.complete();
        });
        emitter.onError(ex -> subscriptions.remove(sub));

        try {
            emitter.send(SseEmitter.event()
                    .name("connected")
                    .data(Map.of("connectedAt", Instant.now().toString())));
        } catch (IOException e) {
            subscriptions.remove(sub);
        }
        return emitter;
    }

    public void publishAfterCommit(LiveEventMessage message) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    notifyAllInstances(message);
                }
            });
        } else {
            notifyAllInstances(message);
        }
    }

    public void notifyAllInstances(LiveEventMessage message) {
        try {
            String json = objectMapper.writeValueAsString(message);
            jdbc.queryForObject(
                    "SELECT pg_notify(:channel, :payload)",
                    new MapSqlParameterSource()
                            .addValue("channel", PG_CHANNEL)
                            .addValue("payload", json),
                    (rs, rowNum) -> null
            );
        } catch (Exception ex) {
            log.warn("Failed to publish pg_notify live event; falling back to local broadcast: {}", ex.getMessage());
            dispatchLocally(message);
        }
    }

    @Scheduled(fixedDelay = 15000)
    public void sendHeartbeats() {
        if (subscriptions.isEmpty()) {
            return;
        }
        String now = Instant.now().toString();
        for (EmitterSubscription sub : subscriptions) {
            try {
                sub.emitter().send(SseEmitter.event()
                        .name("heartbeat")
                        .data(Map.of("ts", now)));
            } catch (Exception ex) {
                subscriptions.remove(sub);
            }
        }
    }

    private void listenLoop(JdbcConnectionDetails details) {
        while (running.get()) {
            try (Connection conn = DriverManager.getConnection(
                    details.getJdbcUrl(),
                    details.getUsername(),
                    details.getPassword()
            )) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("LISTEN " + PG_CHANNEL);
                }
                PGConnection pgConn = conn.unwrap(PGConnection.class);
                while (running.get() && !conn.isClosed()) {
                    PGNotification[] notifications = pgConn.getNotifications(1000);
                    if (notifications != null) {
                        for (PGNotification notification : notifications) {
                            handlePgNotification(notification.getParameter());
                        }
                    }
                }
            } catch (Exception ex) {
                if (running.get()) {
                    log.debug("PostgreSQL LISTEN loop reconnecting: {}", ex.getMessage());
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
    }

    private void handlePgNotification(String payload) {
        if (payload == null || payload.isBlank()) {
            return;
        }
        try {
            LiveEventMessage message = objectMapper.readValue(payload, LiveEventMessage.class);
            dispatchLocally(message);
        } catch (JsonProcessingException ex) {
            log.warn("Failed to parse pg_notify payload: {}", ex.getMessage());
        }
    }

    public void dispatchLocally(LiveEventMessage message) {
        for (EmitterSubscription sub : subscriptions) {
            if (sub.eventFilter() != null
                    && message.eventId() != null
                    && !sub.eventFilter().equals(message.eventId())) {
                continue;
            }
            try {
                sub.emitter().send(SseEmitter.event()
                        .name(message.type())
                        .data(message));
            } catch (Exception ex) {
                subscriptions.remove(sub);
            }
        }
    }

    public int activeSubscribers() {
        return subscriptions.size();
    }

    private record EmitterSubscription(SseEmitter emitter, UUID eventFilter) {}
}
