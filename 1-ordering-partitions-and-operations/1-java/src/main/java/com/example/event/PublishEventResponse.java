package com.example.event;

/**
 * Response record for POST /events — mirrors the TypeScript / Go / C# response contract.
 * Returns HTTP 201 with { status, topic, key }.
 */
public record PublishEventResponse(
    /** Always "queued" — the event was accepted and pushed onto the Kafka topic. */
    String status,

    /** The Kafka topic the event was sent to (e.g. "ordering-events"). */
    String topic,

    /** The partition routing key that was used as the Kafka message key. */
    String key
) {}
