// ingest-api: ASP.NET Core + Confluent.Kafka producer
// Accepts POST /events and appends the event to the Kafka log keyed by partitionKey.

using System.Text.Json;
using Confluent.Kafka;

var builder = WebApplication.CreateBuilder(args);

// Register a single shared producer for the whole app (thread-safe, expensive to create).
// Singleton lifetime is the correct choice: IProducer holds connections and buffers.
builder.Services.AddSingleton<IProducer<string, string>>(_ =>
    new ProducerBuilder<string, string>(new ProducerConfig
    {
        // BootstrapServers read from config layer (env -> appsettings.json).
        BootstrapServers = builder.Configuration["Kafka:Brokers"] ?? "kafka:9092",
    }).Build());

builder.Services.AddControllers();
var app = builder.Build();
app.MapControllers();
app.Run();
