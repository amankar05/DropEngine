package com.dropengine.api.event;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "events")
public class EventEntity {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true)
    private String slug;

    @Column(nullable = false)
    private String name;

    @Column(nullable = false)
    private String venue;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @Column(name = "starts_at", nullable = false)
    private Instant startsAt;

    @Column(name = "is_demo_isolated", nullable = false)
    private boolean demoIsolated;

    @Column(name = "is_active", nullable = false)
    private boolean active;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public UUID getId() {
        return id;
    }

    public String getSlug() {
        return slug;
    }

    public String getName() {
        return name;
    }

    public String getVenue() {
        return venue;
    }

    public String getEventType() {
        return eventType;
    }

    public Instant getStartsAt() {
        return startsAt;
    }

    public boolean isDemoIsolated() {
        return demoIsolated;
    }

    public boolean isActive() {
        return active;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
