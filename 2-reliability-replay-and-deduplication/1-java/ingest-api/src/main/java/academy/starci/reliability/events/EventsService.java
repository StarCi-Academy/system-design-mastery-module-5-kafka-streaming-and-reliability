package academy.starci.reliability.events;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Service — Kafka producer for reliability-events.
 * (EN: Produces events to the reliability-events topic keyed by clientMessageId.)
 */
@Service
public class EventsService {

    private static final Logger log = LoggerFactory.getLogger(EventsService.class);
    private final KafkaTemplate<String, Map<String, Object>> kafka;

    @Value("${app.kafka.topic}")
    private String topic;

    /**
     * Constructor injection — Spring-managed KafkaTemplate.
     * (EN: Constructor injects the KafkaTemplate configured by Spring Kafka auto-config.)
     *
     * @param kafka the KafkaTemplate used to send messages
     */
    public EventsService(KafkaTemplate<String, Map<String, Object>> kafka) {
        this.kafka = kafka;
    }

    /**
     * Logic — produce reliability-events; key = clientMessageId.
     * Code — build envelope → kafka.send(topic, key, value).
     * (EN Logic: Produce reliability-events keyed by clientMessageId so duplicates land on the same partition.)
     * (EN Code: Build envelope map → KafkaTemplate.send(topic, key, value) → return queued response.)
     *
     * @param dto the validated request DTO
     * @return a response map with status, topic, and key
     */
    public Map<String, Object> publish(PublishEventRequest dto) {
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("clientMessageId", dto.clientMessageId());
        envelope.put("type", dto.type());
        // Default payload to empty map so consumers always see a non-null field.
        envelope.put("payload", dto.payload() == null ? Map.of() : dto.payload());
        // simulateFailure defaults to false when the client omits the field.
        envelope.put("simulateFailure", dto.simulateFailure() != null && dto.simulateFailure());
        envelope.put("timestamp", Instant.now().toString());

        // Key = clientMessageId: same key routes to the same partition, preserving per-id order.
        kafka.send(topic, dto.clientMessageId(), envelope);
        log.info("Produced to {} key={}", topic, dto.clientMessageId());
        return Map.of("status", "queued", "topic", topic, "key", dto.clientMessageId());
    }
}
