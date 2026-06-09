package com.starciacademy.ingestapi;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * REST controller for the HTTP produce endpoint.
 * (EN: REST controller for the HTTP produce endpoint.)
 */
@RestController
@RequestMapping("/events")
public class EventsController {

    /** EventsService handles Kafka produce logic. */
    private final EventsService events;

    public EventsController(EventsService events) {
        this.events = events;
    }

    /**
     * Logic: HTTP -> Kafka producer; respond 201 with queued metadata.
     * HTTP 201 = event durably appended to the log (resource created), not yet consumed.
     *
     * @param request validated request body
     * @return {status, topic, key} — same contract as TS/C#/Go variants
     */
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, String> publish(@Valid @RequestBody PublishEventRequest request) {
        return events.publish(request);
    }
}
