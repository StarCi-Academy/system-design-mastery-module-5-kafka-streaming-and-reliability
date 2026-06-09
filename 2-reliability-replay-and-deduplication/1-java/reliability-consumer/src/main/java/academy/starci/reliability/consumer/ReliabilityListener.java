package academy.starci.reliability.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Kafka listener — routes events to the idempotent service; handles duplicate and real errors.
 * (EN: @KafkaListener that decides between idempotent-skip (commit offset) and real-error (DLQ) paths.)
 * Spring Kafka's DefaultErrorHandler + DeadLetterPublishingRecoverer handles the DLQ routing
 * after the configured number of retries when a real exception propagates from this method.
 */
@Component
public class ReliabilityListener {

    private static final Logger log = LoggerFactory.getLogger(ReliabilityListener.class);
    private final ReliabilityService service;

    /**
     * Constructor injection — ReliabilityService.
     * (EN: Constructor injects the service that encapsulates dedup and persist logic.)
     *
     * @param service the idempotent consumer service
     */
    public ReliabilityListener(ReliabilityService service) {
        this.service = service;
    }

    /**
     * Logic — consume reliability-events; swallow duplicates, propagate real errors.
     * Code — @KafkaListener → service.processEvent; catch duplicate → commit offset silently.
     * (EN Logic: Duplicate events are swallowed so offset is committed; real errors propagate to DefaultErrorHandler → DLQ.)
     * (EN Code: catch DuplicateEventException | DataIntegrityViolationException → log+return; let other exceptions propagate.)
     *
     * @param data the deserialized event envelope
     */
    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${app.kafka.group-id}")
    public void handle(EventEnvelope data) {
        try {
            service.processEvent(data);
        } catch (DuplicateEventException | DataIntegrityViolationException ex) {
            // Duplicate (Redis SETNX miss OR Postgres unique-constraint 23505) → idempotent skip.
            // Returning normally commits the offset; throwing would re-deliver and head-of-line-block.
            log.info("Duplicate skipped clientMessageId={}", data.clientMessageId());
        }
        // Any other exception propagates: Spring Kafka DefaultErrorHandler retries, then DLQ.
    }
}
