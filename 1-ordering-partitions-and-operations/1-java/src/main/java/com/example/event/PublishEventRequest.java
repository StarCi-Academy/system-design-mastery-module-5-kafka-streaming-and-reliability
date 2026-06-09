package com.example.event;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.Map;

/**
 * Request record for POST /events.
 * Uses Jakarta Bean Validation so Spring returns HTTP 400 when partitionKey is missing.
 * Implemented as a Java record for immutability (Java 16+).
 */
public record PublishEventRequest(
    /**
     * Routing key — decides the Kafka partition via hash(key) % numPartitions.
     * Must not be blank; absent or blank key → round-robin → lost ordering guarantee.
     */
    @NotBlank(message = "partitionKey must be a string") String partitionKey,

    /** Business event type (e.g. "deposit", "order.event"). */
    @NotBlank(message = "type must be a string") String type,

    /** Arbitrary key-value payload; must be present as an object. */
    @NotNull(message = "payload must be an object") Map<String, Object> payload
) {}
