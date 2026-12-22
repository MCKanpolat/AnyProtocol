using AnyProtocol.Abstraction;
using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace AnyProtocol.Protocol.Kafka.Tests;

[Collection(KafkaCollection.Name)]
public sealed class KafkaBusConformanceTests(KafkaFixture fixture) : BusConformanceTests
{
    protected override TimeSpan Timeout => TimeSpan.FromSeconds(30);

    // Longer than max.poll.interval.ms below.
    protected override TimeSpan LongHandlerDuration => TimeSpan.FromSeconds(9);

    protected override BusTopology CreateTopology(BusTopologySettings settings)
    {
        fixture.RequireKafka();
        var producer = new Dictionary<string, string>(StringComparer.Ordinal);
        if (settings.Partitions > 1)
        {
            // Spread keyless messages over all partitions.
            producer["sticky.partitioning.linger.ms"] = "0";
            producer["partitioner"] = "random";
        }

        return new Topology(new KafkaProtocolOptions
        {
            BootstrapServers = fixture.BootstrapServers,
            TopicPrefix = $"bus-{Guid.NewGuid():N}",
            TopicPartitions = settings.Partitions,
            EnableDeadLetter = settings.DeadLetterEnabled,
            SubscriptionStartupTimeout = TimeSpan.FromSeconds(30),
            ProducerConfig = producer,
            ConsumerConfig = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["max.poll.interval.ms"] = "6000",
                ["session.timeout.ms"] = "6000"
            }
        });
    }

    private sealed class Topology(KafkaProtocolOptions options) : BusTopology
    {
        public override bool HasDeadLetter => true;

        public override IMessagingProtocol CreateServerTransport()
            => new KafkaMessagingProtocol(options);

        public override async ValueTask PrepareDeadLetterAsync(string channel)
        {
            using var admin = new AdminClientBuilder(
                new AdminClientConfig { BootstrapServers = options.BootstrapServers }).Build();
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = DeadLetterTopic(channel),
                    NumPartitions = options.TopicPartitions,
                    ReplicationFactor = 1
                }
            ]);
        }

        public override ValueTask<DeadLetterRecord?> ReadDeadLetterAsync(string channel, TimeSpan timeout)
        {
            using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
            {
                BootstrapServers = options.BootstrapServers,
                GroupId = $"dead-letter-probe-{Guid.NewGuid():N}",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false
            }).Build();
            consumer.Subscribe(DeadLetterTopic(channel));
            var started = System.Diagnostics.Stopwatch.StartNew();
            try
            {
                while (started.Elapsed < timeout)
                {
                    var result = consumer.Consume(TimeSpan.FromMilliseconds(100));
                    if (result?.Message is not null)
                    {
                        var headers = result.Message.Headers.ToDictionary(
                            header => header.Key,
                            header => System.Text.Encoding.UTF8.GetString(header.GetValueBytes()),
                            StringComparer.OrdinalIgnoreCase);
                        return ValueTask.FromResult<DeadLetterRecord?>(
                            new DeadLetterRecord(headers, result.Message.Value ?? []));
                    }
                }

                return ValueTask.FromResult<DeadLetterRecord?>(null);
            }
            finally
            {
                consumer.Close();
            }
        }

        private string DeadLetterTopic(string channel)
            => $"{options.TopicPrefix}.{channel}{options.DeadLetterSuffix}";
    }
}
