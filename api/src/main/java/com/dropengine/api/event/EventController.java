package com.dropengine.api.event;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/events")
public class EventController {

    private final EventService eventService;

    public EventController(EventService eventService) {
        this.eventService = eventService;
    }

    @GetMapping
    public List<EventDtos.EventSummaryDto> listEvents() {
        return eventService.listEvents();
    }

    @GetMapping("/{eventId}")
    public EventDtos.EventDetailDto getEvent(@PathVariable UUID eventId) {
        return eventService.getEventDetail(eventId);
    }
}
