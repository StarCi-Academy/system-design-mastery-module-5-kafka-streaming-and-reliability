// Domain models and configuration shared across producer + consumer.

namespace OrderingKafka;

/// <summary>
/// HTTP request body for POST /events.
/// PartitionKey is declared as a nullable string so the handler can detect its absence.
/// </summary>
public class PublishEventRequest
{
    /// <summary>
    /// Routing key — decides the Kafka partition via hash(key) % numPartitions.
    /// Must not be null or blank; absent key → round-robin → ordering guarantee lost.
    /// </summary>
    public string? PartitionKey { get; set; }

    /// <summary>Business event type (e.g. "deposit", "order.event").</summary>
    public string? Type { get; set; }

    /// <summary>Arbitrary key-value payload provided by the caller.</summary>
    public Dictionary<string, object>? Payload { get; set; }
}

/// <summary>
/// Kafka message envelope — serialized as the Kafka topic value.
/// Carried across all languages with camelCase JSON field names.
/// </summary>
public class Envelope
{
    /// <summary>Business event type.</summary>
    public string? Type { get; set; }

    /// <summary>Arbitrary key-value payload.</summary>
    public Dictionary<string, object>? Payload { get; set; }

    /// <summary>The partition routing key (mirrored from the Kafka message key).</summary>
    public string? PartitionKey { get; set; }

    /// <summary>ISO-8601 timestamp set at produce time.</summary>
    public string? Timestamp { get; set; }
}

/// <summary>
/// Configuration options mapped from the "Kafka" section in appsettings.json.
/// All values can be overridden by environment variables at runtime (Docker Compose).
/// </summary>
public class KafkaOptions
{
    /// <summary>Comma-separated broker addresses (e.g. "kafka:9092").</summary>
    public string Brokers { get; set; } = "kafka:9092";

    /// <summary>Topic to produce and consume (e.g. "ordering-events").</summary>
    public string Topic { get; set; } = "ordering-events";

    /// <summary>Consumer group id — shared by consumer-fast and consumer-slow.</summary>
    public string GroupId { get; set; } = "broker-lesson1-group";

    /// <summary>Client identifier for logging (e.g. "consumer-fast").</summary>
    public string ClientId { get; set; } = "consumer-fast";

    /// <summary>Artificial delay per message in ms; 0 = fast, 3000 = slow.</summary>
    public int ConsumerDelayMs { get; set; } = 0;
}
