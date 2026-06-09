package com.example.event;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * Kafka consumer component — listens on the ordering-events topic.
 * Activated only when KAFKA_GROUP_ID is provided (non-empty).
 * Both consumer-fast (0ms) and consumer-slow (3000ms) use this class;
 * the delay is driven by app.consumer-delay-ms env var.
 */
@Component
@ConditionalOnExpression("!'${spring.kafka.consumer.group-id:}'.isEmpty()")
public class EventConsumer {

    private static final Logger logger = Logger.getLogger(EventConsumer.class.getName());

    /** Monotonically increasing counter — AtomicInteger is safe when concurrency > 1. */
    private final AtomicInteger processed = new AtomicInteger(0);

    /** Identifies this consumer in log output; set via APP_CLIENT_ID env var. */
    @Value("${app.client-id:consumer-fast}")
    private String clientId;

    /** Artificial processing delay in milliseconds; 0 = consumer-fast, 3000 = consumer-slow. */
    @Value("${app.consumer-delay-ms:0}")
    private long consumerDelayMs;

    /**
     * Consumes a message from the ordering-events topic.
     * If consumerDelayMs > 0, sleeps before acknowledging — simulating slow processing.
     * Both consumers share the same group.id so Kafka splits the 3 partitions between them.
     *
     * @param data the deserialized Envelope from Kafka
     * @throws InterruptedException if the sleep is interrupted (propagated to container)
     */
    // Same group.id as the other consumer → Kafka splits the 3 partitions between them.
    @KafkaListener(topics = "${app.topic}")
    public void listen(@Payload Envelope data) throws InterruptedException {
        // Slow consumer sleeps per message, so its offset falls behind → lag accumulates.
        if (consumerDelayMs > 0) {
            Thread.sleep(consumerDelayMs);
        }
        int count = processed.incrementAndGet();
        String partitionKey = data.getPartitionKey() != null ? data.getPartitionKey() : "?";
        String type = data.getType() != null ? data.getType() : "?";
        logger.info("[" + clientId + "] #" + count + " partitionKey=" + partitionKey + " type=" + type);
    }
}
