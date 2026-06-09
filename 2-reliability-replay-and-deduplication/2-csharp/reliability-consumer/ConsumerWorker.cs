// ConsumerWorker — BackgroundService that drives the consume loop.
// (EN: Long-running worker that consumes messages from Kafka and delegates to the handler.)
using System.Text.Json;
using Confluent.Kafka;
using Npgsql;
using StackExchange.Redis;

/// <summary>
/// BackgroundService consumer loop.
/// (EN: Fetches messages from Kafka, runs the idempotent handler, and commits offsets.)
/// </summary>
public sealed class ConsumerWorker : BackgroundService
{
    private readonly IConsumer<string, string> _consumer;
    private readonly IProducer<string, string> _dlqProducer;
    private readonly IDatabase _redis;
    private readonly NpgsqlDataSource _db;
    private readonly ILogger<ConsumerWorker> _logger;
    private readonly string _topic;
    private readonly string _dlqTopic;

    /// <summary>
    /// Initializes the worker with all dependencies injected by the DI container.
    /// (EN: Constructor receives all dependencies resolved from the IServiceProvider.)
    /// </summary>
    public ConsumerWorker(
        IConsumer<string, string> consumer,
        IProducer<string, string> dlqProducer,
        IConnectionMultiplexer redis,
        NpgsqlDataSource db,
        ILogger<ConsumerWorker> logger,
        string topic,
        string dlqTopic)
    {
        _consumer    = consumer;
        _dlqProducer = dlqProducer;
        _redis       = redis.GetDatabase();
        _db          = db;
        _logger      = logger;
        _topic       = topic;
        _dlqTopic    = dlqTopic;
    }

    /// <summary>
    /// Creates the processed_events table on first start if it does not exist.
    /// (EN: Idempotent DDL migration; unique(clientMessageId) is the ground truth guard.)
    /// </summary>
    private async Task EnsureSchemaAsync(CancellationToken ct)
    {
        await using var cmd = _db.CreateCommand("""
            CREATE TABLE IF NOT EXISTS processed_events (
                id                 SERIAL PRIMARY KEY,
                "clientMessageId"  VARCHAR(255) NOT NULL UNIQUE,
                event_type         VARCHAR(255) NOT NULL,
                sequence           BIGINT NOT NULL,
                created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <inheritdoc/>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Wait for Postgres to be reachable before creating the schema.
        for (var attempt = 0; attempt < 30; attempt++)
        {
            try
            {
                await EnsureSchemaAsync(stoppingToken);
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Waiting for Postgres ({Attempt}/30): {Message}", attempt + 1, ex.Message);
                await Task.Delay(2000, stoppingToken);
            }
        }

        _consumer.Subscribe(_topic);
        _logger.LogInformation("reliability-consumer started; topic={Topic} group={Group}", _topic,
            Environment.GetEnvironmentVariable("KAFKA_GROUP_ID") ?? "broker-lesson2-group-csharp");

        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<string, string>? result = null;
            try
            {
                // Consume blocks until a message is available.
                result = _consumer.Consume(stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex) when (ex.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                // Topic not yet created — wait and retry; the topic appears once the first message is produced.
                _logger.LogWarning("Topic not available yet, retrying in 2s: {Reason}", ex.Error.Reason);
                await Task.Delay(2000, stoppingToken);
                continue;
            }
            catch (ConsumeException ex)
            {
                // Other Kafka errors — log and retry.
                _logger.LogWarning("ConsumeException: {Reason} — retrying in 1s", ex.Error.Reason);
                await Task.Delay(1000, stoppingToken);
                continue;
            }

            if (result?.Message is null) continue;

            await HandleAsync(result, stoppingToken);
            // Commit offset after handling (manual commit mode).
            _consumer.Commit(result);
        }

        _consumer.Close();
    }

    /// <summary>
    /// Handles a single message: dedup → persist → or route to DLQ.
    /// (EN: Implements the three-gate idempotency pattern: Redis SETNX → Postgres unique → DLQ fallback.)
    /// </summary>
    private async Task HandleAsync(ConsumeResult<string, string> result, CancellationToken ct)
    {
        EventEnvelope? evt;
        try
        {
            evt = JsonSerializer.Deserialize<EventEnvelope>(result.Message.Value,
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
        }
        catch (JsonException ex)
        {
            // Malformed message — skip to avoid head-of-line blocking.
            _logger.LogWarning("Malformed envelope, skipping: {Error}", ex.Message);
            return;
        }

        if (evt is null) return;

        try
        {
            await ProcessEventAsync(evt, ct);
        }
        catch (DuplicateEventException)
        {
            // Duplicate (Redis SETNX miss) → idempotent skip; offset will be committed normally.
            _logger.LogInformation("Duplicate skipped clientMessageId={Id}", evt.ClientMessageId);
        }
        catch (Npgsql.PostgresException pgEx) when (pgEx.SqlState == "23505")
        {
            // Postgres unique_violation — duplicate survived Redis TTL; still skip idempotently.
            _logger.LogInformation("Duplicate skipped clientMessageId={Id}", evt.ClientMessageId);
        }
        catch (Exception ex)
        {
            // Real processing error → park the message in the DLQ and commit offset.
            // Publishing then committing isolates the bad message for manual replay
            // instead of retrying forever and head-of-line-blocking the partition.
            _logger.LogError("Failed: {Message} — routed to DLQ", ex.Message);
            await PublishToDlqAsync(result, ct);
            _logger.LogWarning("Routed to DLQ {Dlq} clientMessageId={Id}", _dlqTopic, evt.ClientMessageId);
        }
    }

    /// <summary>
    /// Consumer loop: dedup via Redis SETNX, persist to Postgres, route failures to DLQ.
    /// (EN: Atomic Redis SETNX gates processing; Postgres unique is the fallback ground truth.)
    /// </summary>
    private async Task ProcessEventAsync(EventEnvelope evt, CancellationToken ct)
    {
        var dedupKey = $"dedup:event:{evt.ClientMessageId}";

        // SETNX with TTL: first writer wins; a duplicate delivery sees the key already set.
        var acquired = await _redis.StringSetAsync(dedupKey, "1", TimeSpan.FromHours(1), When.NotExists);
        if (!acquired)
        {
            // Duplicate clientMessageId ⇒ idempotent skip; commit offset, do NOT reprocess.
            throw new DuplicateEventException(evt.ClientMessageId);
        }

        // simulateFailure ⇒ throw so the outer retry loop can route the event to the DLQ.
        if (evt.SimulateFailure)
            throw new InvalidOperationException("Simulated processing failure for DLQ demo");

        // Sequence counter proves ordered, exactly-once-effect processing.
        var seq = await _redis.StringIncrementAsync("reliability:sequence");

        // Postgres unique("clientMessageId") is the FINAL idempotency guard (survives Redis flush).
        await using var cmd = _db.CreateCommand(
            """INSERT INTO processed_events ("clientMessageId", event_type, sequence) VALUES ($1, $2, $3)""");
        cmd.Parameters.AddWithValue(evt.ClientMessageId);
        cmd.Parameters.AddWithValue(evt.Type ?? string.Empty);
        cmd.Parameters.AddWithValue(seq);
        await cmd.ExecuteNonQueryAsync(ct);

        _logger.LogInformation("Processed {Id} seq={Seq}", evt.ClientMessageId, seq);
    }

    /// <summary>
    /// Publishes a poison message to the DLQ so the main partition is unblocked.
    /// (EN: Routes the raw Kafka message to the DLQ topic preserving key and value for replay.)
    /// </summary>
    private async Task PublishToDlqAsync(ConsumeResult<string, string> result, CancellationToken ct)
    {
        // Re-use the original message bytes so envelope shape is preserved for manual replay.
        await _dlqProducer.ProduceAsync(_dlqTopic, new Message<string, string>
        {
            Key   = result.Message.Key,
            Value = result.Message.Value,
        }, ct);
    }
}

/// <summary>
/// Envelope deserialized from the Kafka topic.
/// (EN: Mirrors the shape produced by ingest-api; all fields use nullable types to survive schema drift.)
/// </summary>
public sealed class EventEnvelope
{
    public string ClientMessageId { get; set; } = default!;
    public string? Type           { get; set; }
    public bool    SimulateFailure { get; set; }
    public Dictionary<string, object>? Payload { get; set; }
    public string? Timestamp      { get; set; }
}

/// <summary>
/// Signals a duplicate detected by Redis SETNX.
/// (EN: Thrown when StringSetAsync returns false — the key was already present.)
/// </summary>
public sealed class DuplicateEventException : Exception
{
    public DuplicateEventException(string clientMessageId)
        : base($"Duplicate clientMessageId: {clientMessageId}") { }
}
