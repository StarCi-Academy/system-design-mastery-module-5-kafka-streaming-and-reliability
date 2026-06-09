// consumer-a: ASP.NET Core Worker Service + Confluent.Kafka consumer
// Subscribes to platform-events within group broker-lesson0-group.
// Kafka splits partitions across consumer-a and consumer-b (load sharing, no duplicates).

using Confluent.Kafka;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<ConsumerWorker>();
var host = builder.Build();
host.Run();
