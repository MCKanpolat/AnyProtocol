using Testcontainers.Kafka;
using AnyProtocol.Logging.Abstraction;
using System.Text;
using AnyProtocol.Abstraction;
using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using Confluent.Kafka;

namespace AnyProtocol.Protocol.Kafka.Tests;

[Collection(KafkaCollection.Name)]
public sealed class KafkaConformanceTests(KafkaFixture fixture)
    : TransportConformanceTests
{
    protected override TimeSpan Timeout => TimeSpan.FromSeconds(20);

    protected override IMessagingProtocol CreateTransport() => fixture.CreateTransport();
}

[Collection(KafkaCollection.Name)]
public sealed class KafkaProtocolTests(KafkaFixture fixture)
{
    [SkippableFact]
    public async Task Request_reply_channels_are_isolated_per_client()
    {
        fixture.RequireKafka();
        var prefix = $"rpc-{Guid.NewGuid():N}";
        await using var server = fixture.CreateTransport(prefix);
        await using var firstClient = fixture.CreateTransport(prefix);
        await using var secondClient = fixture.CreateTransport(prefix);
        await using var responder = await server.SubscribeAsync(
            "orders.lookup",
            async (request, cancellationToken) =>
            {
                var responseHeaders = new MessageHeaders
                {
                    [HeaderNames.CorrelationId] = request.Headers[HeaderNames.CorrelationId],
                    [HeaderNames.RequestId] = request.Headers[HeaderNames.RequestId],
                    [HeaderNames.MessageType] = MessageType.Response.ToString()
                };
                await server.SendAsync(
                    request.Headers[HeaderNames.ReplyTo]!,
                    new TransportEnvelope(responseHeaders, request.Body),
                    cancellationToken);
            },
            new SubscriptionOptions { ConsumerGroup = $"{prefix}.servers" });
        await using var firstEngine = new RequestReplyEngine(firstClient);
        await using var secondEngine = new RequestReplyEngine(secondClient);

        var results = new List<string>();
        for (var index = 0; index < 10; index++)
        {
            results.AddRange(
                await Task.WhenAll(
                    RequestAsync(firstEngine, $"first-{index}"),
                    RequestAsync(secondEngine, $"second-{index}")));
        }

        Assert.Equal(20, results.Distinct(StringComparer.Ordinal).Count());
    }

    [SkippableFact]
    public async Task Failed_delivery_is_not_committed_and_is_read_again()
    {
        fixture.RequireKafka();
        await using var transport = fixture.CreateTransport($"reread-{Guid.NewGuid():N}");
        var bodies = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var subscription = await transport.SubscribeAsync(
            "events.failed",
            (envelope, _) =>
            {
                bodies.Enqueue(Encoding.UTF8.GetString(envelope.Body.Span));
                if (bodies.Count < 3)
                {
                    throw new InvalidOperationException("not yet");
                }

                completed.TrySetResult();
                return ValueTask.CompletedTask;
            });

        await transport.SendAsync(
            "events.failed",
            new TransportEnvelope(new MessageHeaders(), Encoding.UTF8.GetBytes("payload")));
        await completed.Task.WaitAsync(TimeSpan.FromSeconds(20));

        Assert.Equal(["payload", "payload", "payload"], bodies);
    }

    [SkippableFact]
    public async Task Partition_key_is_used_as_Kafka_key_and_preserves_partition_order()
    {
        fixture.RequireKafka();
        var prefix = $"keys-{Guid.NewGuid():N}";
        var channel = "orders.partitioned";
        var topic = $"{prefix}.{channel}";
        await using var transport = fixture.CreateTransport(prefix);
        await using var readiness = await transport.SubscribeAsync(
            channel,
            (_, _) => ValueTask.CompletedTask);

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = fixture.BootstrapServers,
            GroupId = $"inspect-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };
        using var consumer = new ConsumerBuilder<string, byte[]>(consumerConfig).Build();
        consumer.Subscribe(topic);

        for (var index = 0; index < 10; index++)
        {
            await transport.SendAsync(
                channel,
                new TransportEnvelope(
                    new MessageHeaders { [HeaderNames.PartitionKey] = "customer-42" },
                    Encoding.UTF8.GetBytes(index.ToString())));
        }

        var consumed = new List<ConsumeResult<string, byte[]>>();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (consumed.Count < 10)
        {
            consumed.Add(consumer.Consume(timeout.Token));
        }

        Assert.All(consumed, result => Assert.Equal("customer-42", result.Message.Key));
        Assert.Single(consumed.Select(result => result.Partition.Value).Distinct());
        Assert.Equal(
            Enumerable.Range(0, 10).Select(index => index.ToString()),
            consumed.Select(result => Encoding.UTF8.GetString(result.Message.Value)));
    }

    [SkippableTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Handled_message_is_committed_before_its_partition_is_given_up(bool rebalance)
    {
        fixture.RequireKafka();
        var prefix = $"committed-{Guid.NewGuid():N}";
        var options = new SubscriptionOptions { ConsumerGroup = $"{prefix}.workers" };
        // Too long to pass during the test: only giving up the partition can commit. The attempt to
        // turn the background commit off must be ignored.
        KafkaMessagingProtocol CreateTransport() => new(new KafkaProtocolOptions
        {
            BootstrapServers = fixture.BootstrapServers,
            TopicPrefix = prefix,
            ConsumerConfig = new Dictionary<string, string>
            {
                ["auto.commit.interval.ms"] = "600000",
                ["enable.auto.commit"] = "false"
            }
        });
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = fixture.BootstrapServers }).Build();
        async Task<long> CommittedMessagesAsync()
        {
            var groups = await admin.ListConsumerGroupOffsetsAsync(
                [new ConsumerGroupTopicPartitions(options.ConsumerGroup, null)]);
            return groups[0].Partitions.Sum(partition => Math.Max(0, partition.Offset.Value));
        }

        await using var transport = CreateTransport();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscription = await transport.SubscribeAsync(
            "orders.committed",
            (_, _) =>
            {
                handled.TrySetResult();
                return ValueTask.CompletedTask;
            },
            options);
        await using var _ = subscription;
        await transport.SendAsync("orders.committed", new TransportEnvelope(new MessageHeaders(), new byte[1]));
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(20));
        await Task.Delay(500);
        Assert.Equal(0, await CommittedMessagesAsync());

        if (rebalance)
        {
            await using var joining = await transport.SubscribeAsync(
                "orders.committed",
                static (_, _) => ValueTask.CompletedTask,
                options);
            await EventuallyAsync(async () => await CommittedMessagesAsync() == 1);
        }
        else
        {
            await subscription.DisposeAsync();
            await EventuallyAsync(async () => await CommittedMessagesAsync() == 1);
        }
    }

    [SkippableFact]
    public async Task In_flight_delivery_completes_during_consumer_group_rebalance()
    {
        fixture.RequireKafka();
        var prefix = $"rebalance-{Guid.NewGuid():N}";
        await using var transport = fixture.CreateTransport(prefix);
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = 0;
        async ValueTask HandleFirst(TransportEnvelope _, CancellationToken cancellationToken)
        {
            firstStarted.TrySetResult();
            await releaseFirst.Task.WaitAsync(cancellationToken);
            if (Interlocked.Increment(ref handled) == 2)
            {
                allHandled.TrySetResult();
            }
        }

        ValueTask HandleSecond(TransportEnvelope _, CancellationToken __)
        {
            if (Interlocked.Increment(ref handled) == 2)
            {
                allHandled.TrySetResult();
            }

            return ValueTask.CompletedTask;
        }

        var options = new SubscriptionOptions { ConsumerGroup = $"{prefix}.workers" };
        await using var first = await transport.SubscribeAsync(
            "orders.rebalance",
            HandleFirst,
            options);
        await transport.SendAsync(
            "orders.rebalance",
            new TransportEnvelope(new MessageHeaders(), Encoding.UTF8.GetBytes("first")));
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(20));

        var secondTask = transport.SubscribeAsync("orders.rebalance", HandleSecond, options).AsTask();
        await Task.Delay(500);
        releaseFirst.TrySetResult();
        await using var second = await secondTask.WaitAsync(TimeSpan.FromSeconds(20));
        await transport.SendAsync(
            "orders.rebalance",
            new TransportEnvelope(new MessageHeaders(), Encoding.UTF8.GetBytes("second")));

        await allHandled.Task.WaitAsync(TimeSpan.FromSeconds(20));
        Assert.Equal(2, Volatile.Read(ref handled));
    }

    [SkippableFact]
    public async Task Subscription_recovers_after_the_broker_was_unreachable()
    {
        fixture.RequireKafka();
        await using var broker = new KafkaBuilder("confluentinc/cp-kafka:7.6.0").Build();
        await broker.StartAsync();
        await using var transport = new KafkaMessagingProtocol(
            new KafkaProtocolOptions
            {
                BootstrapServers = broker.GetBootstrapAddress(),
                ConsumerConfig = new Dictionary<string, string> { ["session.timeout.ms"] = "6000" }
            });
        // A broker that just started may not have elected its controller, which topic creation needs.
        await EventuallyAsync(async () =>
        {
            try
            {
                await transport.SendAsync("orders.outage.warm-up", Envelope("warm-up"));
                return true;
            }
            catch (KafkaException)
            {
                return false;
            }
        });
        var bodies = new System.Collections.Concurrent.ConcurrentQueue<string>();
        await using var subscription = await transport.SubscribeAsync(
            "orders.outage",
            (envelope, _) =>
            {
                bodies.Enqueue(Encoding.UTF8.GetString(envelope.Body.Span));
                return ValueTask.CompletedTask;
            },
            new SubscriptionOptions { ConsumerGroup = "outage-workers" });
        await transport.SendAsync("orders.outage", Envelope("before"));
        await EventuallyAsync(() => bodies.Contains("before"));

        // Longer than the session timeout, so the group expels the consumer.
        await broker.PauseAsync();
        await Task.Delay(TimeSpan.FromSeconds(10));
        await broker.UnpauseAsync();
        await transport.SendAsync("orders.outage", Envelope("after"));

        await EventuallyAsync(() => bodies.Contains("after"));
    }

    [SkippableFact]
    public async Task Subscription_runs_no_more_consumers_than_partitions()
    {
        fixture.RequireKafka();
        var prefix = $"capped-{Guid.NewGuid():N}";
        await using var transport = fixture.CreateTransport(prefix);
        var group = $"{prefix}.workers";
        await using var subscription = await transport.SubscribeAsync(
            "orders.capped",
            static (_, _) => ValueTask.CompletedTask,
            new SubscriptionOptions { ConsumerGroup = group, MaxConcurrency = 8 });
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = fixture.BootstrapServers }).Build();

        async Task<int> MembersAsync()
        {
            var described = await admin.DescribeConsumerGroupsAsync([group]);
            return described.ConsumerGroupDescriptions[0].Members.Count;
        }

        // The default topic has three partitions.
        await EventuallyAsync(async () => await MembersAsync() >= 3);
        await Task.Delay(TimeSpan.FromSeconds(5));
        Assert.Equal(3, await MembersAsync());
    }

    [SkippableFact]
    public async Task Consumer_that_fails_fatally_is_recreated()
    {
        fixture.RequireKafka();
        var prefix = $"fenced-{Guid.NewGuid():N}";
        var logs = new CapturingLogWriterFactory();
        // Two members with one static identity: the broker fences the older one fatally.
        KafkaProtocolOptions Options() => new()
        {
            BootstrapServers = fixture.BootstrapServers,
            TopicPrefix = prefix,
            ConsumerConfig = new Dictionary<string, string> { ["group.instance.id"] = $"{prefix}-member" }
        };
        await using var transport = new KafkaMessagingProtocol(Options());
        transport.Attach(new TransportRuntimeContext(logs));
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var group = new SubscriptionOptions { ConsumerGroup = $"{prefix}.workers" };
        await using var subscription = await transport.SubscribeAsync(
            "orders.fenced",
            (_, _) =>
            {
                handled.TrySetResult();
                return ValueTask.CompletedTask;
            },
            group);

        await using (var intruder = new KafkaMessagingProtocol(Options()))
        {
            await using var other = await intruder.SubscribeAsync(
                "orders.fenced",
                static (_, _) => ValueTask.CompletedTask,
                group);
            await EventuallyAsync(() => logs.Contains(AnyProtocolLogEvents.SubscriptionFaulted));
        }

        await transport.SendAsync("orders.fenced", Envelope("after"));
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(60));

        Assert.True(logs.Contains(AnyProtocolLogEvents.SubscriptionRestarted));
        await EventuallyAsync(async () =>
            (await transport.CheckReadinessAsync()).State == TransportReadinessState.Ready);
    }

    private static TransportEnvelope Envelope(string body)
        => new(new MessageHeaders(), Encoding.UTF8.GetBytes(body));

    private static Task EventuallyAsync(Func<bool> condition)
        => EventuallyAsync(() => Task.FromResult(condition()));

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        var started = System.Diagnostics.Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(started.Elapsed < TimeSpan.FromSeconds(60), "Timed out.");
            await Task.Delay(50);
        }
    }

    private static async Task<string> RequestAsync(RequestReplyEngine engine, string value)
    {
        var response = await engine.RequestAsync(
            "orders.lookup",
            new TransportEnvelope(new MessageHeaders(), Encoding.UTF8.GetBytes(value)),
            TimeSpan.FromSeconds(20));
        return Encoding.UTF8.GetString(response.Body.Span);
    }
}
