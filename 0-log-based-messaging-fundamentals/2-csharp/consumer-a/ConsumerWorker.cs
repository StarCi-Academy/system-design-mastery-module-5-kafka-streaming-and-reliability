using System.Text.Json;
using Confluent.Kafka;

/// <summary>
/// Background worker that consumes from the Kafka topic within the shared consumer group.
/// (EN: Background worker that consumes from the Kafka topic within the shared consumer group.)
/// </summary>
public class ConsumerWorker : BackgroundService
{
    private readonly IConsumer<string, string> _consumer;
    private readonly string _topic;
    private readonly string _clientId;
    private readonly int _delayMs;
    private readonly ILogger<ConsumerWorker> _logger;
    private int _processed;

    public ConsumerWorker(IConfiguration config, ILogger<ConsumerWorker> logger)
    {
        _topic = config["Kafka:Topic"] ?? "platform-events";
        // Client id used in log lines to distinguish consumer-a vs consumer-b.
        _clientId = config["Kafka:ClientId"] ?? "consumer";
        // Optional delay per message to simulate slow consumer (Flow 5 lag demo).
        _delayMs = int.TryParse(config["Kafka:ConsumerDelayMs"], out var d) ? d : 0;
        _logger = logger;
        _consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = config["Kafka:Brokers"] ?? "kafka:9092",
            // Same GroupId as consumer-b -> Kafka splits 3 partitions across both consumers.
            GroupId = config["Kafka:GroupId"] ?? "broker-lesson0-group",
            // Start from earliest so replay (Flow 3) and scaling tests work correctly.
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }).Build();
    }

    /// <summary>
    /// Poll loop: each consumer in the group owns a disjoint subset of partitions.
    /// Reading a message advances this group's offset; the log record is NOT deleted.
    /// Retries on transient errors (e.g. topic not yet created when consumer starts).
    /// </summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _consumer.Subscribe(_topic);
        // Poll loop: each consumer in the group owns a disjoint subset of partitions.
        await Task.Run(() =>
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = _consumer.Consume(stoppingToken);
                    _processed++;
                    using var doc = JsonDocument.Parse(result.Message.Value);
                    // Extract partitionKey from the envelope for log visibility.
                    var partitionKey = doc.RootElement.TryGetProperty("partitionKey", out var pk)
                        ? pk.GetString() : "?";
                    // Log which partition this consumer instance handled.
                    _logger.LogInformation("[{ClientId}] #{N} partition={Partition} key={Key}",
                        _clientId, _processed, result.Partition.Value, partitionKey);

                    // Simulate slow consumer when CONSUMER_DELAY_MS > 0 (Flow 5 lag demo).
                    if (_delayMs > 0)
                    {
                        Thread.Sleep(_delayMs);
                    }
                }
                catch (ConsumeException ex) when (!stoppingToken.IsCancellationRequested)
                {
                    // Topic not yet created (broker: unknown topic) — wait and retry.
                    // This is expected on startup before the producer sends the first event.
                    _logger.LogWarning("[{ClientId}] consume error (retrying): {Msg}", _clientId, ex.Error.Reason);
                    Thread.Sleep(2000);
                }
            }
        }, stoppingToken);
    }

    public override void Dispose()
    {
        _consumer.Close();
        _consumer.Dispose();
        base.Dispose();
    }
}
