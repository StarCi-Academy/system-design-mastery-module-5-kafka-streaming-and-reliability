package com.starciacademy.consumerapp;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Kafka consumer component — subscribes to the topic within the shared consumer group.
 * (EN: Kafka consumer component — subscribes to the topic within the shared consumer group.)
 */
@Component
public class EventsConsumer {

    private static final Logger log = LoggerFactory.getLogger(EventsConsumer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Thread-safe counter for messages processed by this consumer instance. */
    private final AtomicInteger processed = new AtomicInteger();

    /** Client id read from env — used in log lines so Flow 2 distinguishes consumer-a vs consumer-b. */
    @Value("${app.kafka.client-id}")
    private String clientId;

    /** Optional sleep per message to simulate slow processing (Flow 5 lag demo). */
    @Value("${app.kafka.consumer-delay-ms}")
    private long consumerDelayMs;

    /**
     * All consumers share group "broker-lesson0-group": Kafka splits 3 partitions across them.
     * Each partition is assigned to exactly ONE consumer in the group (load sharing, no duplicates).
     * Value is deserialized as String; we parse JSON manually to avoid extra serializer config.
     *
     * @param record raw Kafka record carrying the JSON string value
     */
    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${app.kafka.group-id}")
    public void handle(ConsumerRecord<String, String> record) throws Exception {
        // Simulate slow consumer when CONSUMER_DELAY_MS > 0 (Flow 5 lag demo).
        if (consumerDelayMs > 0) {
            Thread.sleep(consumerDelayMs);
        }
        // Parse JSON envelope manually — avoids requiring Spring JsonDeserializer and its classpath needs.
        Map<String, Object> data = MAPPER.readValue(record.value(), new TypeReference<>() {});
        int n = processed.incrementAndGet();
        // Each consumer only sees the partitions assigned to it within the group.
        log.info("[{}] #{} partition={} partitionKey={} type={}",
                clientId, n, record.partition(),
                data.getOrDefault("partitionKey", "?"),
                data.getOrDefault("type", "?"));
    }
}
