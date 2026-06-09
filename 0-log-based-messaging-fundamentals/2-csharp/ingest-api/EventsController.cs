using System.Text.Json;
using Confluent.Kafka;
using Microsoft.AspNetCore.Mvc;

/// <summary>
/// REST controller for the HTTP produce endpoint.
/// (EN: REST controller for the HTTP produce endpoint.)
/// </summary>
[ApiController]
[Route("events")]
public class EventsController : ControllerBase
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;
    private readonly ILogger<EventsController> _logger;

    public EventsController(IProducer<string, string> producer, IConfiguration config,
                            ILogger<EventsController> logger)
    {
        _producer = producer;
        // Topic name from config layer (env overrides appsettings.json).
        _topic = config["Kafka:Topic"] ?? "platform-events";
        _logger = logger;
    }

    /// <summary>
    /// Logic: accept HTTP body -> append to Kafka log -> return 201 queued metadata.
    /// HTTP 201 = event durably written to the log (resource created), not yet consumed.
    /// </summary>
    [HttpPost]
    public async Task<IActionResult> Publish([FromBody] PublishEventDto dto)
    {
        // partitionKey selects the target partition; default "default" when absent.
        var partitionKey = string.IsNullOrEmpty(dto.PartitionKey) ? "default" : dto.PartitionKey;
        var envelope = JsonSerializer.Serialize(new
        {
            type = dto.Type,
            payload = dto.Payload,
            partitionKey,
            // ISO-8601 timestamp for auditability.
            timestamp = DateTime.UtcNow.ToString("o"),
        });

        // Append the event to the partitioned Kafka log keyed by partitionKey.
        // Kafka hashes the key to pick a partition: same key -> same partition, preserving order.
        await _producer.ProduceAsync(_topic, new Message<string, string> { Key = partitionKey, Value = envelope });
        _logger.LogInformation("Produced to {Topic} key={Key}", _topic, partitionKey);

        // Return same {status, topic, key} contract as TS/Java/Go variants.
        return StatusCode(201, new { status = "queued", topic = _topic, key = partitionKey });
    }
}
