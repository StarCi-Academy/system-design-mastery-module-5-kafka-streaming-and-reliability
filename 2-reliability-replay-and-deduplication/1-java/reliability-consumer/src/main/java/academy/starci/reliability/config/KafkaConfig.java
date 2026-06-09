package academy.starci.reliability.config;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka error-handler config — bounded retries + DeadLetterPublishingRecoverer.
 * (EN: Configures DefaultErrorHandler with fixed back-off and DLQ routing on retry exhaustion.)
 * After RETRY_ATTEMPTS retries, the poison message is published to the DLQ topic.
 */
@Configuration
public class KafkaConfig {

    /** Number of retries before routing to DLQ. */
    private static final long RETRY_ATTEMPTS = 3L;
    /** Back-off interval between retries in milliseconds. */
    private static final long RETRY_INTERVAL_MS = 1000L;

    @Value("${app.kafka.dlq-topic}")
    private String dlqTopic;

    /**
     * Logic — configure DefaultErrorHandler to retry RETRY_ATTEMPTS times, then DLQ.
     * Code — DeadLetterPublishingRecoverer routes exhausted messages to dlqTopic partition 0.
     * (EN Logic: Bounded retry prevents infinite head-of-line blocking; DLQ isolates poison messages.)
     * (EN Code: FixedBackOff(RETRY_INTERVAL_MS, RETRY_ATTEMPTS) → DeadLetterPublishingRecoverer → DefaultErrorHandler.)
     *
     * @param kafkaTemplate the auto-configured KafkaTemplate used by the DLQ recoverer
     * @return the error handler wired into all @KafkaListener containers
     */
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> kafkaTemplate) {
        // DeadLetterPublishingRecoverer routes to dlqTopic after retries are exhausted.
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                // Publish all failures to the single DLQ topic (partition 0) regardless of source partition.
                (record, ex) -> new TopicPartition(dlqTopic, 0)
        );
        // FixedBackOff: retry up to RETRY_ATTEMPTS times with RETRY_INTERVAL_MS gap.
        return new DefaultErrorHandler(recoverer, new FixedBackOff(RETRY_INTERVAL_MS, RETRY_ATTEMPTS));
    }
}
