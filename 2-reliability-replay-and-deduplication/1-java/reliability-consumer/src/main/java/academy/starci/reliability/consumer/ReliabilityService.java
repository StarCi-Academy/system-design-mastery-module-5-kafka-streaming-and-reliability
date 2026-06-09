package academy.starci.reliability.consumer;

import academy.starci.reliability.entity.ProcessedEvent;
import academy.starci.reliability.entity.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Service — idempotent consumer logic: Redis SETNX dedup + Postgres persist.
 * (EN: Encapsulates the deduplication path and sequence-counter logic for each consumed event.)
 */
@Service
public class ReliabilityService {

    private static final Logger log = LoggerFactory.getLogger(ReliabilityService.class);
    private final StringRedisTemplate redis;
    private final ProcessedEventRepository repo;

    /**
     * Constructor injection — Redis template and JPA repository.
     * (EN: Constructor injects the Redis template and JPA repository.)
     *
     * @param redis the Spring Data Redis template
     * @param repo  the JPA repository for processed_events
     */
    public ReliabilityService(StringRedisTemplate redis, ProcessedEventRepository repo) {
        this.redis = redis;
        this.repo = repo;
    }

    /**
     * Logic — idempotent process: SETNX dedup → simulateFailure → persist.
     * Code — redis.opsForValue().setIfAbsent NX → DuplicateEventException if seen; repo.save.
     * (EN Logic: Atomic Redis SETNX gates the processing; Postgres unique constraint is the fallback ground truth.)
     * (EN Code: setIfAbsent with TTL → throw DuplicateEventException on miss; INCR sequence → JPA save.)
     *
     * @param data the deserialized event envelope
     */
    public void processEvent(EventEnvelope data) {
        String dedupKey = "dedup:event:" + data.clientMessageId();

        // SETNX with TTL: only the first arrival wins the key; later arrivals see null and skip.
        Boolean acquired = redis.opsForValue()
                .setIfAbsent(dedupKey, "1", Duration.ofHours(1));
        if (!Boolean.TRUE.equals(acquired)) {
            // Signal duplicate so the listener can commit offset without side-effects.
            throw new DuplicateEventException(data.clientMessageId());
        }

        // simulateFailure forces the retry/DLQ path for the lesson demo.
        // Delete the dedup key so that DefaultErrorHandler retries see a fresh key (not a duplicate).
        if (Boolean.TRUE.equals(data.simulateFailure())) {
            redis.delete(dedupKey);
            throw new IllegalStateException("Simulated processing failure for DLQ demo");
        }

        // Monotonic sequence shared across all instances; proves ordered processing.
        Long seq = redis.opsForValue().increment("reliability:sequence");
        repo.save(new ProcessedEvent(data.clientMessageId(), data.type(), seq));
        log.info("Processed {} seq={}", data.clientMessageId(), seq);
    }
}
