package com.starciacademy.ingestapi;

import jakarta.validation.constraints.NotBlank;
import java.util.Map;

/**
 * HTTP request body for POST /events.
 * (EN: HTTP request body for POST /events.)
 *
 * @param type         event type, e.g. "order.created" — required
 * @param partitionKey Kafka partition key — optional, defaults to "default" in service
 * @param payload      arbitrary event data — required
 */
public record PublishEventRequest(
        @NotBlank String type,
        String partitionKey,
        Map<String, Object> payload
) {}
