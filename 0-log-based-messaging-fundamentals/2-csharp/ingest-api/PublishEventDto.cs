using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;

/// <summary>
/// HTTP request body for POST /events.
/// (EN: HTTP request body for POST /events.)
/// </summary>
public class PublishEventDto
{
    /// <summary>Event type, e.g. "order.created".</summary>
    [Required]
    [JsonPropertyName("type")]
    public string Type { get; set; } = string.Empty;

    /// <summary>Kafka partition key — optional; defaults to "default" when empty.</summary>
    [JsonPropertyName("partitionKey")]
    public string? PartitionKey { get; set; }

    /// <summary>Arbitrary event data.</summary>
    [JsonPropertyName("payload")]
    public Dictionary<string, object>? Payload { get; set; }
}
