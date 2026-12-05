package com.dropengine.api.live;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.UUID;

@RestController
@RequestMapping("/api")
public class LiveEventController {

    private final LiveEventBroker broker;

    public LiveEventController(LiveEventBroker broker) {
        this.broker = broker;
    }

    @GetMapping(value = "/events/{eventId}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamEvent(@PathVariable UUID eventId) {
        return broker.subscribe(eventId);
    }

    @GetMapping(value = "/ops/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamAllOps() {
        return broker.subscribe(null);
    }
}
