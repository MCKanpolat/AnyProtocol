using AnyProtocol.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using Xunit;

namespace AnyProtocol.Conformance;

public abstract class TransportConformanceTests
{
    protected abstract IMessagingProtocol CreateTransport();

    protected virtual TimeSpan Timeout => TimeSpan.FromSeconds(2);

    [SkippableFact]
    public async Task Capability_contract_matches_declared_semantics()
    {
        await using var transport = CreateTransport();

        Assert.IsAssignableFrom<ISendTransport>(transport);
        Assert.IsAssignableFrom<ISubscriptionTransport>(transport);
        Assert.Equal(
            transport.Capabilities.HasFlag(TransportCapabilities.CompetingConsumers),
            transport.Semantics.SupportsCompetingConsumers);
    }

    [SkippableFact]
    public async Task Pre_cancelled_send_does_not_reach_a_subscriber()
    {
        await using var transport = CreateTransport();
        var sender = Assert.IsAssignableFrom<ISendTransport>(transport);
        var subscriber = Assert.IsAssignableFrom<ISubscriptionTransport>(transport);
        var received = 0;
        await using var subscription = await subscriber.SubscribeAsync(
            "conformance.cancelled",
            (_, _) =>
            {
                Interlocked.Increment(ref received);
                return ValueTask.CompletedTask;
            });
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => sender.SendAsync(
                    "conformance.cancelled",
                    new TransportEnvelope(new MessageHeaders(), ReadOnlyMemory<byte>.Empty),
                    cancellation.Token)
                .AsTask());
        await Task.Delay(50);

        Assert.Equal(0, Volatile.Read(ref received));
    }

    [SkippableFact]
    public async Task Readiness_probe_is_non_destructive_when_supported()
    {
        await using var transport = CreateTransport();
        if (transport is not ITransportReadiness readiness)
        {
            return;
        }

        var result = await readiness.CheckReadinessAsync();

        Assert.NotEqual(TransportReadinessState.NotReady, result.State);
    }

    [SkippableFact]
    public async Task Send_and_subscribe_preserve_body_and_headers()
    {
        await using var transport = CreateTransport();
        var sender = Assert.IsAssignableFrom<ISendTransport>(transport);
        var subscriber = Assert.IsAssignableFrom<ISubscriptionTransport>(transport);
        var received = new TaskCompletionSource<TransportEnvelope>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        await using var subscription = await subscriber.SubscribeAsync(
            "conformance.roundtrip",
            (envelope, _) =>
            {
                received.TrySetResult(envelope);
                return ValueTask.CompletedTask;
            });
        var headers = new MessageHeaders
        {
            [HeaderNames.MessageId] = "message-1",
            ["x-custom"] = "custom-value"
        };

        await sender.SendAsync(
            "conformance.roundtrip",
            new TransportEnvelope(headers, new byte[] { 1, 2, 3 }));
        var envelope = await received.Task.WaitAsync(Timeout);

        Assert.Equal("message-1", envelope.Headers[HeaderNames.MessageId]);
        Assert.Equal("custom-value", envelope.Headers["X-CUSTOM"]);
        Assert.Equal(new byte[] { 1, 2, 3 }, envelope.Body.ToArray());
    }

    [SkippableFact]
    public async Task Publish_subscribe_fans_out_to_independent_subscribers()
    {
        await using var transport = CreateTransport();
        var sender = Assert.IsAssignableFrom<ISendTransport>(transport);
        var subscriber = Assert.IsAssignableFrom<ISubscriptionTransport>(transport);
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var firstSubscription = await subscriber.SubscribeAsync(
            "conformance.fanout",
            (_, _) =>
            {
                first.TrySetResult();
                return ValueTask.CompletedTask;
            });
        await using var secondSubscription = await subscriber.SubscribeAsync(
            "conformance.fanout",
            (_, _) =>
            {
                second.TrySetResult();
                return ValueTask.CompletedTask;
            });

        await sender.SendAsync(
            "conformance.fanout",
            new TransportEnvelope(new MessageHeaders(), ReadOnlyMemory<byte>.Empty));

        await Task.WhenAll(first.Task, second.Task).WaitAsync(Timeout);
    }

    [SkippableFact]
    public async Task Escaped_handler_exception_is_logged()
    {
        await using var transport = CreateTransport();
        var logs = new CapturingLogWriterFactory();
        var aware = Assert.IsAssignableFrom<ITransportRuntimeAware>(transport);
        aware.Attach(new TransportRuntimeContext(logs));
        aware.Attach(new TransportRuntimeContext(logs));
        var sender = Assert.IsAssignableFrom<ISendTransport>(transport);
        var subscriber = Assert.IsAssignableFrom<ISubscriptionTransport>(transport);
        var failure = new InvalidOperationException("The handler failure must be visible.");
        var deliveries = 0;
        await using var subscription = await subscriber.SubscribeAsync(
            "conformance.escaped",
            (_, _) => Interlocked.Increment(ref deliveries) == 1
                ? ValueTask.FromException(failure)
                : ValueTask.CompletedTask,
            new SubscriptionOptions { ConsumerGroup = "escaped" });

        await sender.SendAsync(
            "conformance.escaped",
            new TransportEnvelope(new MessageHeaders(), ReadOnlyMemory<byte>.Empty));
        var started = System.Diagnostics.Stopwatch.StartNew();
        while (!logs.Entries.Any(entry => ReferenceEquals(entry.Exception, failure)))
        {
            Assert.True(started.Elapsed < Timeout, "The handler exception was not logged.");
            await Task.Delay(20);
        }
    }

    [SkippableFact]
    public async Task Consumer_group_delivers_each_message_once()
    {
        await using var transport = CreateTransport();
        var sender = Assert.IsAssignableFrom<ISendTransport>(transport);
        var subscriber = Assert.IsAssignableFrom<ISubscriptionTransport>(transport);
        var received = 0;
        var allReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ValueTask Handle(TransportEnvelope _, CancellationToken __)
        {
            if (Interlocked.Increment(ref received) == 20)
            {
                allReceived.TrySetResult();
            }

            return ValueTask.CompletedTask;
        }

        var options = new SubscriptionOptions { ConsumerGroup = "workers" };
        await using var firstSubscription =
            await subscriber.SubscribeAsync("conformance.group", Handle, options);
        await using var secondSubscription =
            await subscriber.SubscribeAsync("conformance.group", Handle, options);

        for (var index = 0; index < 20; index++)
        {
            await sender.SendAsync(
                "conformance.group",
                new TransportEnvelope(new MessageHeaders(), ReadOnlyMemory<byte>.Empty));
        }

        await allReceived.Task.WaitAsync(Timeout);
        await Task.Delay(50);
        Assert.Equal(20, Volatile.Read(ref received));
    }
}
