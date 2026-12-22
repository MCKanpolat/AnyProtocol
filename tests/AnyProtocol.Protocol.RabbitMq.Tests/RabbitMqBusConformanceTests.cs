using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using RabbitMQ.Client;

namespace AnyProtocol.Protocol.RabbitMq.Tests;

[Collection(RabbitMqCollection.Name)]
public sealed class RabbitMqBusConformanceTests(RabbitMqFixture fixture) : BusConformanceTests
{
    protected override TimeSpan Timeout => TimeSpan.FromSeconds(30);

    protected override BusTopology CreateTopology(BusTopologySettings settings)
    {
        fixture.RequireRabbitMq();
        return new Topology(
            fixture.CreateOptions() with { EnableDeadLetter = settings.DeadLetterEnabled });
    }

    private sealed class Topology(RabbitMqProtocolOptions options) : BusTopology
    {
        public override bool HasDeadLetter => true;

        public override IMessagingProtocol CreateServerTransport()
            => new RabbitMqMessagingProtocol(options);

        public override async ValueTask PrepareDeadLetterAsync(string channel)
        {
            await using var connection = await ConnectAsync();
            await using var model = await connection.CreateChannelAsync();
            var name = options.ExchangeName + options.DeadLetterSuffix;
            await model.ExchangeDeclareAsync(name, ExchangeType.Topic, durable: true, autoDelete: false);
            await model.QueueDeclareAsync(name, durable: true, exclusive: false, autoDelete: false);
            await model.QueueBindAsync(name, name, "#");
        }

        public override async ValueTask<DeadLetterRecord?> ReadDeadLetterAsync(
            string channel,
            TimeSpan timeout)
        {
            await using var connection = await ConnectAsync();
            await using var model = await connection.CreateChannelAsync();
            var started = System.Diagnostics.Stopwatch.StartNew();
            while (started.Elapsed < timeout)
            {
                var result = await model.BasicGetAsync(
                    options.ExchangeName + options.DeadLetterSuffix,
                    autoAck: true);
                if (result is not null)
                {
                    var envelope = RabbitMqEnvelopeMapper.FromDelivery(result.BasicProperties, result.Body);
                    return new DeadLetterRecord(
                        envelope.Headers.ToDictionary(pair => pair.Key, pair => pair.Value),
                        envelope.Body.ToArray());
                }

                await Task.Delay(50);
            }

            return null;
        }

        private Task<IConnection> ConnectAsync()
            => new ConnectionFactory { Uri = options.ConnectionUri }.CreateConnectionAsync();
    }
}
