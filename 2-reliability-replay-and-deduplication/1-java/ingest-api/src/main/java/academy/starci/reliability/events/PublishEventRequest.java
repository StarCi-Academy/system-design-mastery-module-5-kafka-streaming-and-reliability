package academy.starci.reliability.events;

import jakarta.validation.constraints.NotBlank;
import java.util.Map;

/**
 * Request DTO — validated input for POST /events.
 * (EN: Request DTO for the publish endpoint; clientMessageId is the idempotency key.)
 *
 * @param clientMessageId stable unique id chosen by the client; same id = same logical event.
 * @param type            business event type, e.g. "order.created".
 * @param payload         optional free-form business data.
 * @param simulateFailure when true the consumer throws to exercise the retry/DLQ path.
 */
public record PublishEventRequest(
        @NotBlank String clientMessageId,
        @NotBlank String type,
        Map<String, Object> payload,
        Boolean simulateFailure
) {}
