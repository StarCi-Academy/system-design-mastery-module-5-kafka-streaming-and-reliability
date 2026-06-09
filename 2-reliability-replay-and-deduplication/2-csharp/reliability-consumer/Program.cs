// reliability-consumer — idempotent Kafka consumer: Redis SETNX dedup + Postgres ground truth + DLQ.
// (EN: Worker service that consumes reliability-events, deduplicates via Redis SETNX,
//      persists to Postgres, and routes real failures to the DLQ topic.)
using Confluent.Kafka;
using Npgsql;
using StackExchange.Redis;

// Dependency injection setup.
var builder = Host.CreateApplicationBuilder(args);

// Read config from environment; defaults allow running via Docker Compose without a .env file.
var kafkaBrokers = Environment.GetEnvironmentVariable("KAFKA_BROKERS") ?? "kafka:9092";
var kafkaTopic   = Environment.GetEnvironmentVariable("KAFKA_TOPIC")   ?? "reliability-events";
var kafkaGroupId = Environment.GetEnvironmentVariable("KAFKA_GROUP_ID") ?? "broker-lesson2-group-csharp";
var dlqTopic     = Environment.GetEnvironmentVariable("KAFKA_DLQ_TOPIC") ?? "reliability-events-dlq";
var redisAddr    = $"{Environment.GetEnvironmentVariable("REDIS_HOST") ?? "redis"}:{Environment.GetEnvironmentVariable("REDIS_PORT") ?? "6379"}";
var pgHost       = Environment.GetEnvironmentVariable("POSTGRES_HOST") ?? "postgres";
var pgPort       = Environment.GetEnvironmentVariable("POSTGRES_PORT") ?? "5432";
var pgUser       = Environment.GetEnvironmentVariable("POSTGRES_USER") ?? "postgres";
var pgPass       = Environment.GetEnvironmentVariable("POSTGRES_PASSWORD") ?? "postgres";
var pgDb         = Environment.GetEnvironmentVariable("POSTGRES_DB") ?? "reliability_lab";
var pgConnStr    = $"Host={pgHost};Port={pgPort};Username={pgUser};Password={pgPass};Database={pgDb}";

// Register Redis multiplexer as singleton — ConnectionMultiplexer is thread-safe.
builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
    ConnectionMultiplexer.Connect(redisAddr));

// Register Postgres connection factory.
builder.Services.AddSingleton<NpgsqlDataSource>(_ =>
    NpgsqlDataSource.Create(pgConnStr));

// Register Kafka consumer.
builder.Services.AddSingleton<IConsumer<string, string>>(_ =>
{
    var config = new ConsumerConfig
    {
        BootstrapServers = kafkaBrokers,
        GroupId          = kafkaGroupId,
        AutoOffsetReset  = AutoOffsetReset.Earliest,
        // Manual commit so we control exactly when the offset is committed.
        EnableAutoCommit = false,
    };
    return new ConsumerBuilder<string, string>(config).Build();
});

// Register Kafka DLQ producer.
builder.Services.AddSingleton<IProducer<string, string>>(_ =>
{
    var config = new ProducerConfig { BootstrapServers = kafkaBrokers, Acks = Acks.All };
    return new ProducerBuilder<string, string>(config).Build();
});

// Register the consumer worker.
builder.Services.AddHostedService<ConsumerWorker>(sp => new ConsumerWorker(
    sp.GetRequiredService<IConsumer<string, string>>(),
    sp.GetRequiredService<IProducer<string, string>>(),
    sp.GetRequiredService<IConnectionMultiplexer>(),
    sp.GetRequiredService<NpgsqlDataSource>(),
    sp.GetRequiredService<ILogger<ConsumerWorker>>(),
    kafkaTopic,
    dlqTopic
));

await builder.Build().RunAsync();
