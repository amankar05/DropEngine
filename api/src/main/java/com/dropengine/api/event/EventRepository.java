package com.dropengine.api.event;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface EventRepository extends JpaRepository<EventEntity, UUID> {
    List<EventEntity> findByActiveTrueOrderByCreatedAtAsc();
    Optional<EventEntity> findBySlug(String slug);
}
