using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using RabbitMQ.Client;

namespace AnyProtocol.Protocol.RabbitMq.Tests;

[Collection(RabbitMqCollection.Name)]
public sealed class RabbitMqRetryTests(RabbitMqFixture fixture)
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    [SkippableFact]
    public async Task Failed_delivery_returns_to_the_queue_until_the_handler_accepts_it()
    {
        fixture.RequireRabbitMq();
        var options = fixture.CreateOptions();
        await using var probe = await DeadLetterProbe.CreateAsync(options);
        await using var transport = new RabbitMqMessagingProtocol(options);
        var calls = 0;
        var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var subscription = await transport.SubscribeAsync(
            "orders.requeued",
            (_, _) =>
            {
                if (Interlocked.Increment(ref calls) < 3)
                {
                    throw new InvalidOperationException("not yet");
                }

                completed.TrySetResult();
                return ValueTask.CompletedTask;
            },
            new SubscriptionOptions { ConsumerGroup = $"workers-{Guid.NewGuid():N}" });

        await transport.SendAsync(
            "orders.requeued",
            new TransportEnvelope(new MessageHeaders(), "retry"u8.ToArray()));
        await completed.Task.WaitAsync(Timeout);

        Assert.Equal(3, Volatile.Read(ref calls));
        Assert.Null(await probe.TryGetAsync(TimeSpan.FromMilliseconds(500)));
    }

    [SkippableFact]
    public async Task Classifier_failure_dead_letters_the_message_without_leaking_details()
    {
        fixture.RequireRabbitMq();
        var options = fixture.CreateOptions();
        await using var probe = await DeadLetterProbe.CreateAsync(options);
        await using var host = await BusHost.StartAsync(
            new RabbitMqMessagingProtocol(options),
            link => link.AddEventHandler<BusEvent, BusEventHandler>(e => e
                .UseTransport("bus")
                .ConsumerGroup("classifier")
                .WithDelivery(new DeliveryPolicy
                {
                    ShouldRetry = static _ => throw new ApplicationException("classifier secret")
                })));
        host.Probe.OnEvent = _ => throw new InvalidOperationException("handler secret");

        await host.Get<IEventPublisher<BusEvent>>().PublishAsync(new BusEvent { Id = "classifier" });
        var deadLetter = await probe.TryGetAsync(Timeout);

        Assert.NotNull(deadLetter);
        Assert.Equal(1, host.Probe.AttemptsFor("classifier"));
        Assert.Equal(nameof(InvalidOperationException), deadLetter.Headers[HeaderNames.DeadLetterErrorType]);
        Assert.Equal("handler_failed", deadLetter.Headers[HeaderNames.DeadLetterError]);
        Assert.DoesNotContain(deadLetter.Headers.Values, value => value.Contains("secret"));
    }

    private sealed class DeadLetterProbe(IConnection connection, IChannel channel, string queueName)
        : IAsyncDisposable
    {
        public static async ValueTask<DeadLetterProbe> CreateAsync(RabbitMqProtocolOptions options)
        {
            var connection = await new ConnectionFactory { Uri = options.ConnectionUri }
                .CreateConnectionAsync();
            var channel = await connection.CreateChannelAsync();
            var entityName = options.ExchangeName + options.DeadLetterSuffix;
            await channel.ExchangeDeclareAsync(entityName, ExchangeType.Topic, durable: true, autoDelete: false);
            await channel.QueueDeclareAsync(entityName, durable: true, exclusive: false, autoDelete: false);
            await channel.QueueBindAsync(entityName, entityName, "#");
            return new DeadLetterProbe(connection, channel, entityName);
        }

        public async ValueTask<TransportEnvelope?> TryGetAsync(TimeSpan timeout)
        {
            var started = System.Diagnostics.Stopwatch.StartNew();
            while (started.Elapsed < timeout)
            {
                var result = await channel.BasicGetAsync(queueName, autoAck: true);
                if (result is not null)
                {
                    return RabbitMqEnvelopeMapper.FromDelivery(result.BasicProperties, result.Body);
                }

                await Task.Delay(50);
            }

            return null;
        }

        public async ValueTask DisposeAsync()
        {
            await channel.DisposeAsync();
            await connection.DisposeAsync();
        }
    }
}
