// Background consumer service — poll loop for ordering-events topic.

using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace OrderingKafka;

/// <summary>
/// Hosted background service that consumes messages from the Kafka topic.
/// Both consumer-fast (0ms) and consumer-slow (3000ms) use this class.
/// The artificial delay is driven by the CONSUMER_DELAY_MS environment variable.
/// </summary>
public class KafkaConsumerService : BackgroundService
{
    private readonly IOptions<KafkaOptions> _options;

    /// <summary>
    /// Injects the Kafka options from DI; actual values may be overridden by env vars at runtime.
    /// </summary>
    public KafkaConsumerService(IOptions<KafkaOptions> options) => _options = options;

    /// <summary>
    /// Long-running consume loop.
    /// Resolves broker / topic / group / client-id / delay from env vars (Docker Compose injects these)
    /// falling back to appsettings.json values.
    /// </summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Environment variables take priority over appsettings.json — Compose always sets these.
        var brokers = Environment.GetEnvironmentVariable("KAFKA_BROKERS") ?? _options.Value.Brokers;
        var topic = Environment.GetEnvironmentVariable("KAFKA_TOPIC") ?? _options.Value.Topic;
        var groupId = Environment.GetEnvironmentVariable("KAFKA_GROUP_ID") ?? _options.Value.GroupId;
        var clientId = Environment.GetEnvironmentVariable("KAFKA_CLIENT_ID") ?? _options.Value.ClientId;
        // Parse CONSUMER_DELAY_MS; fall back to options value if env var is absent.
        var consumerDelayMs = int.TryParse(
            Environment.GetEnvironmentVariable("CONSUMER_DELAY_MS"), out var delay)
            ? delay : _options.Value.ConsumerDelayMs;

        var config = new ConsumerConfig
        {
            BootstrapServers = brokers,
            GroupId = groupId,   // Same group.id → partitions are split between fast and slow.
            ClientId = clientId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(topic);
        var processed = 0;

        // Yield so the HTTP server starts in parallel before the consume loop begins.
        await Task.Yield();
        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<string, string>? result = null;
            try
            {
                result = consumer.Consume(stoppingToken);
            }
            catch (ConsumeException ex) when (ex.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                // Topic not yet created (broker starting up) — wait and retry.
                Console.WriteLine($"[{clientId}] topic not ready yet, retrying in 2s...");
                await Task.Delay(2000, stoppingToken);
                continue;
            }
            if (result != null)
            {
                // Slow consumer injects a fixed delay per message → offset falls behind → lag grows.
                if (consumerDelayMs > 0)
                    await Task.Delay(consumerDelayMs, stoppingToken);

                processed++;
                // Deserialize the JSON value into an Envelope for logging.
                var envelope = System.Text.Json.JsonSerializer.Deserialize<Envelope>(
                    result.Message.Value,
                    new System.Text.Json.JsonSerializerOptions
                    { PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.CamelCase });
                var pKey = envelope?.PartitionKey ?? "?";
                var type = envelope?.Type ?? "?";
                Console.WriteLine($"[{clientId}] #{processed} partitionKey={pKey} type={type}");
            }
        }
    }
}
