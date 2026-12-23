using System.Text;
using AnyProtocol.Abstraction;
using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using Confluent.Kafka;
using Testcontainers.Kafka;

namespace AnyProtocol.Protocol.Kafka.Tests;

[Collection(KafkaCollection.Name)]
public sealed class KafkaTopicLifecycleTests(KafkaFixture fixture)
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    [SkippableFact]
    public async Task Client_reply_and_stream_topics_are_deleted_when_it_stops()
    {
        fixture.RequireKafka();
        var prefix = $"lifecycle-{Guid.NewGuid():N}";
        await using var server = await BusHost.StartAsync(
            fixture.CreateTransport(prefix),
            link => link.AddServer<IBusService, BusService>(options => options.UseTransport("bus")));

        for (var cycle = 0; cycle < 3; cycle++)
        {
            await using var client = await BusHost.StartAsync(
                fixture.CreateTransport(prefix),
                link => link.AddClient<IBusService>(
                    options => options.UseTransport("bus").WithTimeout(Timeout)));
            var service = client.Get<IBusService>();
            Assert.Equal("one", (await service.EchoAsync(new BusRequest("one"), default)).Id);
            await foreach (var _ in service.StreamAsync(new BusRequest("many") { Count = 2 }, default))
            {
            }

            Assert.Equal(2, Topics(prefix).Count(IsReplyTopic));
            await client.StopAsync();
        }

        // Long enough for the still running server to refresh its metadata.
        await Task.Delay(TimeSpan.FromSeconds(3));
        Assert.Empty(Topics(prefix).Where(IsReplyTopic));
    }

    [SkippableFact]
    public async Task Ungrouped_subscription_receives_only_what_is_published_while_it_listens()
    {
        fixture.RequireKafka();
        var prefix = $"ungrouped-{Guid.NewGuid():N}";
        await using var sender = fixture.CreateTransport(prefix);
        await sender.SendAsync("notices", Envelope("history"));

        for (var run = 0; run < 2; run++)
        {
            var received = new System.Collections.Concurrent.ConcurrentQueue<string>();
            var arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var listener = fixture.CreateTransport(prefix);
            await using var subscription = await listener.SubscribeAsync(
                "notices",
                (envelope, _) =>
                {
                    received.Enqueue(Encoding.UTF8.GetString(envelope.Body.Span));
                    arrived.TrySetResult();
                    return ValueTask.CompletedTask;
                },
                new SubscriptionOptions { MaxConcurrency = 3 });

            await sender.SendAsync("notices", Envelope($"live-{run}"));
            await arrived.Task.WaitAsync(Timeout);
            await Task.Delay(500);

            Assert.Equal([$"live-{run}"], received);
        }
    }

    [SkippableFact]
    public async Task Broker_that_creates_topics_on_demand_serves_replies_without_AutoCreateTopics()
    {
        fixture.RequireKafka();
        var prefix = $"on-demand-{Guid.NewGuid():N}";
        await using var server = await BusHost.StartAsync(
            fixture.CreateTransport(prefix),
            link => link.AddServer<IBusService, BusService>(options => options.UseTransport("bus")));
        await using var client = await BusHost.StartAsync(
            new KafkaMessagingProtocol(
                new KafkaProtocolOptions
                {
                    BootstrapServers = fixture.BootstrapServers,
                    TopicPrefix = prefix,
                    AutoCreateTopics = false
                }),
            link => link.AddClient<IBusService>(
                options => options.UseTransport("bus").WithTimeout(Timeout)));

        var reply = await client.Get<IBusService>().EchoAsync(new BusRequest("one"), default);

        Assert.Equal("one", reply.Id);
    }

    [SkippableFact]
    public async Task Reply_topic_that_cannot_exist_fails_the_request_with_the_reason()
    {
        fixture.RequireKafka();
        await using var broker = new KafkaBuilder("confluentinc/cp-kafka:7.6.0")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .Build();
        await broker.StartAsync();
        await using var transport = new KafkaMessagingProtocol(
            new KafkaProtocolOptions
            {
                BootstrapServers = broker.GetBootstrapAddress(),
                AutoCreateTopics = false,
                SubscriptionStartupTimeout = TimeSpan.FromSeconds(10)
            });
        await using var engine = new RequestReplyEngine(transport);

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(
            () => engine.RequestAsync(
                    "orders.lookup",
                    Envelope("request"),
                    Timeout)
                .AsTask());

        Assert.Contains("AutoCreateTopics", failure.Message, StringComparison.Ordinal);
        Assert.Contains("_anyprotocol.reply.", failure.Message, StringComparison.Ordinal);
    }

    private static bool IsReplyTopic(string topic)
        => topic.Contains("_anyprotocol.reply.", StringComparison.Ordinal) ||
           topic.Contains("_anyprotocol.stream.", StringComparison.Ordinal);

    private string[] Topics(string prefix)
    {
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = fixture.BootstrapServers }).Build();
        return admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics
            .Select(topic => topic.Topic)
            .Where(topic => topic.StartsWith(prefix, StringComparison.Ordinal))
            .ToArray();
    }

    private static TransportEnvelope Envelope(string body)
        => new(new MessageHeaders(), Encoding.UTF8.GetBytes(body));
}
