package academy.starci.reliability.consumer;

import java.util.Map;

/**
 * Envelope deserialized from the Kafka topic.
 * (EN: Mirrors the envelope shape produced by ingest-api; all fields are optional to survive schema drift.)
 *
 * @param clientMessageId idempotency key
 * @param type            business event type
 * @param payload         optional free-form data
 * @param simulateFailure when true the consumer throws to exercise the DLQ path
 * @param timestamp       ISO-8601 ingest timestamp
 */
public record EventEnvelope(
        String clientMessageId,
        String type,
        Map<String, Object> payload,
        Boolean simulateFailure,
        String timestamp
) {}
