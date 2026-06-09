// ingest-api — ASP.NET Core Minimal API: HTTP → Kafka producer.
// (EN: Accepts POST /events, builds an envelope, and publishes to Kafka keyed by clientMessageId.)
using System.ComponentModel.DataAnnotations;
using System.Text.Json;
using Confluent.Kafka;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<IProducer<string, string>>(sp =>
{
    // Kafka producer config — reads brokers from environment for Docker Compose compatibility.
    var config = new ProducerConfig
    {
        BootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BROKERS") ?? "kafka:9092",
        // Acks.All ensures the broker acknowledges the write before ProduceAsync returns.
        Acks = Acks.All,
    };
    return new ProducerBuilder<string, string>(config).Build();
});

var app = builder.Build();

// POST /events — validate body, produce to Kafka, return 201.
app.MapPost("/events", async (PublishEventDto dto, IProducer<string, string> producer,
    ILogger<Program> logger, IConfiguration config) =>
{
    // Validate required fields manually (minimal API does not run DataAnnotations automatically).
    if (string.IsNullOrEmpty(dto.ClientMessageId) || string.IsNullOrEmpty(dto.Type))
        return Results.BadRequest(new { error = "clientMessageId and type are required" });

    var topic = config["KAFKA_TOPIC"] ?? "reliability-events";

    // Build the envelope persisted to the log; timestamp stamped at ingest time.
    var envelope = new
    {
        clientMessageId = dto.ClientMessageId,
        type = dto.Type,
        payload = dto.Payload ?? new Dictionary<string, object>(),
        simulateFailure = dto.SimulateFailure ?? false,
        timestamp = DateTime.UtcNow.ToString("o"),
    };

    // Key = clientMessageId ⇒ all duplicates land on the SAME partition, preserving order.
    await producer.ProduceAsync(topic, new Message<string, string>
    {
        Key = dto.ClientMessageId,
        Value = JsonSerializer.Serialize(envelope),
    });

    logger.LogInformation("Produced to {Topic} key={Key}", topic, dto.ClientMessageId);
    // 201 Created: event accepted; processing is async in reliability-consumer.
    return Results.Created("", new { status = "queued", topic, key = dto.ClientMessageId });
});

// Bind to 0.0.0.0 so Docker's published port is reachable from the host.
var port = Environment.GetEnvironmentVariable("PORT") ?? "3000";
app.Urls.Add($"http://0.0.0.0:{port}");
app.Run();

// Request DTO — clientMessageId is the idempotency key supplied by the client.
public sealed class PublishEventDto
{
    // Required: stable unique id chosen by the client; same id ⇒ same logical event.
    [Required]
    public string ClientMessageId { get; set; } = default!;

    // Required: business event type, e.g. "order.created".
    [Required]
    public string Type { get; set; } = default!;

    // Optional: free-form business data.
    public Dictionary<string, object>? Payload { get; set; }

    // Optional: when true the consumer throws to exercise the retry/DLQ path.
    public bool? SimulateFailure { get; set; }
}
