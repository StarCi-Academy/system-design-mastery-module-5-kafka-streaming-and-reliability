package com.starciacademy.ingestapi;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;

/**
 * Kafka producer service — appends HTTP events to the topic log.
 * (EN: Kafka producer service — appends HTTP events to the topic log.)
 */
@Service
public class EventsService {

    private static final Logger log = LoggerFactory.getLogger(EventsService.class);

    /** KafkaTemplate is thread-safe; shared singleton for all HTTP requests. */
    private final KafkaTemplate<String, Object> kafkaTemplate;

    /** Topic name injected from application.yml / env. */
    private final String topic;

    public EventsService(KafkaTemplate<String, Object> kafkaTemplate,
                         @Value("${app.kafka.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    /**
     * Append the event to the Kafka log; partitionKey selects the partition (default "default").
     * Code: build envelope map → kafkaTemplate.send(topic, key, envelope) → return queued metadata.
     *
     * @param request incoming HTTP request body
     * @return map with status, topic, and key — identical contract across all 4 languages
     */
    public Map<String, String> publish(PublishEventRequest request) {
        // Use "default" when no partitionKey supplied — ensures deterministic partition routing.
        String partitionKey = request.partitionKey() != null ? request.partitionKey() : "default";
        Map<String, Object> envelope = Map.of(
                "type", request.type(),
                "payload", request.payload(),
                "partitionKey", partitionKey,
                // ISO-8601 timestamp for auditability.
                "timestamp", Instant.now().toString());
        // Kafka hashes the message key to pick a partition: same key -> same partition.
        kafkaTemplate.send(topic, partitionKey, envelope);
        log.info("Produced to {} key={}", topic, partitionKey);
        return Map.of("status", "queued", "topic", topic, "key", partitionKey);
    }
}
