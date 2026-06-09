package academy.starci.reliability.events;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * REST controller — POST /events endpoint.
 * (EN: Accepts event publish requests and delegates to EventsService.)
 */
@RestController
@RequestMapping("/events")
public class EventsController {

    private final EventsService service;

    /**
     * Constructor injection — EventsService.
     * (EN: Constructor injects the EventsService.)
     *
     * @param service the events service
     */
    public EventsController(EventsService service) {
        this.service = service;
    }

    /**
     * Logic — HTTP → Kafka producer; 201 queued immediately.
     * Code — @Valid body → service.publish → 201 response.
     * (EN Logic: Accept POST /events, validate, produce to Kafka, return 201.)
     * (EN Code: @Valid ensures clientMessageId + type are present before delegating to service.)
     *
     * @param dto the request body
     * @return the publish result with status, topic, and key
     */
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, Object> publish(@Valid @RequestBody PublishEventRequest dto) {
        return service.publish(dto);
    }
}
