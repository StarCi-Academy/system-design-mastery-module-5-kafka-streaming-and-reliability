// Ordering Kafka demo — ASP.NET Core minimal API + Confluent.Kafka
// Exposes POST /events (producer) and runs a background consumer.
// Environment variables override appsettings.json values in Docker Compose.

using Confluent.Kafka;
using Microsoft.Extensions.Options;
using OrderingKafka;

var builder = WebApplication.CreateBuilder(args);

// Bind the Kafka section from appsettings.json / environment.
builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));

// Register the Confluent.Kafka IProducer as a singleton — one producer per process.
builder.Services.AddSingleton<IProducer<string, string>>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
    // Resolve brokers from env first, then options — same priority as consumer.
    var brokers = Environment.GetEnvironmentVariable("KAFKA_BROKERS") ?? options.Brokers;
    var config = new ProducerConfig { BootstrapServers = brokers };
    return new ProducerBuilder<string, string>(config).Build();
});

// Register the background consumer service only when KAFKA_GROUP_ID is provided.
// The ordering-producer container does not set KAFKA_GROUP_ID, so it skips the consumer.
// consumer-fast and consumer-slow set KAFKA_GROUP_ID in Compose → consumer activates.
if (!string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("KAFKA_GROUP_ID")))
{
    builder.Services.AddHostedService<KafkaConsumerService>();
}

var app = builder.Build();

// POST /events — produce a message with key = partitionKey.
app.MapPost("/events", async (
    PublishEventRequest request,
    IProducer<string, string> producer,
    IOptions<KafkaOptions> options) =>
{
    // partitionKey is required: missing or blank key must be rejected before producing.
    if (string.IsNullOrWhiteSpace(request.PartitionKey))
    {
        return Results.Json(new
        {
            statusCode = 400,
            message = new[] { "partitionKey must be a string" },
            error = "Bad Request"
        }, statusCode: 400);
    }

    // Resolve topic from environment or options (Compose always sets KAFKA_TOPIC).
    var topic = Environment.GetEnvironmentVariable("KAFKA_TOPIC") ?? options.Value.Topic;
    var partitionKey = request.PartitionKey;

    // Build the envelope — same structure as TS / Java / Go.
    var envelope = new Envelope
    {
        Type = request.Type,
        Payload = request.Payload,
        PartitionKey = partitionKey,
        Timestamp = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
    };
    // Serialize envelope to JSON string for the Kafka value.
    var valueString = System.Text.Json.JsonSerializer.Serialize(envelope,
        new System.Text.Json.JsonSerializerOptions
        { PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.CamelCase });

    // The message Key drives partition selection: same key -> same partition -> FIFO.
    var message = new Message<string, string> { Key = partitionKey, Value = valueString };
    await producer.ProduceAsync(topic, message);
    Console.WriteLine($"Produced to {topic} key={partitionKey}");

    return Results.Json(new { status = "queued", topic = topic, key = partitionKey }, statusCode: 201);
});

app.Run();
