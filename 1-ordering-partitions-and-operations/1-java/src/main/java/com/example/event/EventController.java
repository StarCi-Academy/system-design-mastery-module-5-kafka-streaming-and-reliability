package com.example.event;

import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.logging.Logger;

/**
 * REST controller — POST /events.
 * Validates the request with @Valid, emits to Kafka using partitionKey as the message key,
 * and returns HTTP 201 { status, topic, key }.
 */
@RestController
@RequestMapping("/events")
@Validated
public class EventController {

    private static final Logger logger = Logger.getLogger(EventController.class.getName());

    /** Spring Kafka template used to produce messages; key=String, value=Object (JSON). */
    private final KafkaTemplate<String, Object> kafkaTemplate;

    /** Topic name injected from application.yml → env var APP_TOPIC. */
    private final String topic;

    /**
     * Constructs the controller with the Kafka template and topic name.
     *
     * @param kafkaTemplate Spring Kafka producer abstraction
     * @param topic         Kafka topic, resolved from ${app.topic}
     */
    public EventController(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${app.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    /**
     * Handles POST /events.
     * Returns 201 Created; missing partitionKey fails @Valid → 400.
     *
     * @param request validated request body containing partitionKey, type, payload
     * @return HTTP 201 with { status="queued", topic, key=partitionKey }
     */
    @PostMapping
    public ResponseEntity<PublishEventResponse> publish(@Valid @RequestBody PublishEventRequest request) {
        String partitionKey = request.partitionKey();

        // Build the envelope — same structure as TypeScript / Go / C# variants.
        Envelope envelope = new Envelope(
            request.type(),
            request.payload(),
            partitionKey,
            Instant.now().toString()
        );

        // The 2nd argument is the Kafka message key; it decides the partition.
        // Same partitionKey -> same partition -> FIFO order preserved.
        kafkaTemplate.send(topic, partitionKey, envelope);
        logger.info("Produced to " + topic + " key=" + partitionKey);

        return new ResponseEntity<>(
            new PublishEventResponse("queued", topic, partitionKey),
            HttpStatus.CREATED
        );
    }
}
