package com.example.event;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

/**
 * Envelope wraps the event payload that travels on the Kafka topic.
 * All fields are camelCase to match the TypeScript / Go contracts.
 */
public class Envelope {

    /** Business event type (e.g. "deposit", "order.event"). */
    @JsonProperty("type")
    private String type;

    /** Arbitrary key-value payload provided by the caller. */
    @JsonProperty("payload")
    private Map<String, Object> payload;

    /**
     * The partition routing key — same key always lands in the same partition.
     * Carried inside the envelope so consumers can log it without reading the Kafka header.
     */
    @JsonProperty("partitionKey")
    private String partitionKey;

    /** ISO-8601 timestamp set by the producer at publish time. */
    @JsonProperty("timestamp")
    private String timestamp;

    // No-arg constructor required by Jackson deserialization.
    public Envelope() {}

    /** Full constructor used by the producer handler. */
    public Envelope(String type, Map<String, Object> payload, String partitionKey, String timestamp) {
        this.type = type;
        this.payload = payload;
        this.partitionKey = partitionKey;
        this.timestamp = timestamp;
    }

    // --- Getters (Jackson needs them for serialization) ---

    /** Returns the event type string. */
    public String getType() { return type; }

    /** Returns the payload map. */
    public Map<String, Object> getPayload() { return payload; }

    /** Returns the partition routing key. */
    public String getPartitionKey() { return partitionKey; }

    /** Returns the ISO timestamp. */
    public String getTimestamp() { return timestamp; }

    // --- Setters (Jackson needs them for deserialization) ---

    /** Sets the event type. */
    public void setType(String type) { this.type = type; }

    /** Sets the payload. */
    public void setPayload(Map<String, Object> payload) { this.payload = payload; }

    /** Sets the partition key. */
    public void setPartitionKey(String partitionKey) { this.partitionKey = partitionKey; }

    /** Sets the timestamp. */
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }
}
