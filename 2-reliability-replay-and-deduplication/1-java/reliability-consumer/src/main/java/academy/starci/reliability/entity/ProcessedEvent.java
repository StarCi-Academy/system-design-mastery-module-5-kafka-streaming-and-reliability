package academy.starci.reliability.entity;

import jakarta.persistence.*;
import java.time.Instant;

/**
 * JPA entity — processed_events table.
 * unique(clientMessageId) is the ground truth idempotency guard.
 * (EN: Persisted record for each successfully processed event; unique constraint prevents double-insert.)
 */
@Entity
@Table(name = "processed_events", uniqueConstraints = {
        @UniqueConstraint(columnNames = "client_message_id")
})
public class ProcessedEvent {

    /** Auto-incremented surrogate key. */
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** Idempotency key supplied by the client; UNIQUE in the DB. */
    @Column(name = "client_message_id", nullable = false, unique = true)
    private String clientMessageId;

    /** Business event type, e.g. "order.created". */
    @Column(name = "event_type", nullable = false)
    private String eventType;

    /** Monotonic sequence from Redis INCR; proves events are processed in order. */
    @Column(nullable = false)
    private Long sequence;

    /** Persisted at insert time; useful for DLQ replay debugging. */
    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    /** No-arg constructor required by JPA. */
    public ProcessedEvent() {}

    /**
     * Convenience constructor used by ReliabilityService.
     *
     * @param clientMessageId the idempotency key
     * @param eventType       the business event type
     * @param sequence        the Redis INCR sequence number
     */
    public ProcessedEvent(String clientMessageId, String eventType, Long sequence) {
        this.clientMessageId = clientMessageId;
        this.eventType = eventType;
        this.sequence = sequence;
    }

    // Getters — required by JPA proxies.
    public Long getId() { return id; }
    public String getClientMessageId() { return clientMessageId; }
    public String getEventType() { return eventType; }
    public Long getSequence() { return sequence; }
    public Instant getCreatedAt() { return createdAt; }
}
