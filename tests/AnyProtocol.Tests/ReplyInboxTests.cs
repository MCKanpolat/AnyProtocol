using AnyProtocol.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using Xunit;

namespace AnyProtocol.Tests;

public sealed class ReplyInboxTests
{
    [Fact]
    public async Task One_subscription_routes_out_of_order_concurrent_requests()
    {
        var transport = new InboxTransport();
        await using var inbox = new ReplyInbox(transport, "replies");
        var registrations = Enumerable.Range(0, 64)
            .Select(index => (RequestId: $"request-{index}", Completion: Completion()))
            .ToArray();

        await Task.WhenAll(registrations.Select(registration => inbox.RegisterAsync(
                registration.RequestId,
                registration.Completion,
                CancellationToken.None)
            .AsTask()));

        foreach (var registration in registrations.Reverse())
        {
            await transport.DeliverAsync(Reply(registration.RequestId));
        }

        await Task.WhenAll(registrations.Select(registration => registration.Completion.Task));
        Assert.Equal(1, transport.SubscribeCount);
    }

    [Fact]
    public async Task Late_unregister_does_not_remove_a_newer_registration()
    {
        var transport = new InboxTransport();
        await using var inbox = new ReplyInbox(transport, "replies");
        var first = Completion();

        await inbox.RegisterAsync("request", first, CancellationToken.None);
        inbox.Unregister("request", first);

        var second = Completion();
        await inbox.RegisterAsync("request", second, CancellationToken.None);
        inbox.Unregister("request", first);

        var reply = Reply("request");
        await transport.DeliverAsync(reply);

        Assert.Same(reply, await second.Task.WaitAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task Unknown_and_duplicate_replies_are_ignored()
    {
        var transport = new InboxTransport();
        await using var inbox = new ReplyInbox(transport, "replies");
        var completion = Completion();

        await inbox.RegisterAsync("known", completion, CancellationToken.None);
        await transport.DeliverAsync(Reply("unknown"));

        var reply = Reply("known");
        await transport.DeliverAsync(reply);
        await transport.DeliverAsync(reply);

        Assert.Same(reply, await completion.Task.WaitAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task Reply_without_a_request_id_is_logged_and_dropped()
    {
        var transport = new InboxTransport();
        var logs = new EventRecordingLogWriter();
        await using var inbox = new ReplyInbox(transport, "replies", logs);
        var completion = Completion();
        await inbox.RegisterAsync("known", completion, CancellationToken.None);

        await transport.DeliverAsync(new TransportEnvelope(
            new MessageHeaders { [HeaderNames.CorrelationId] = "known" },
            ReadOnlyMemory<byte>.Empty));

        Assert.False(completion.Task.IsCompleted);
        Assert.Equal([AnyProtocolLogEvents.ReplyDiscarded], logs.Events);
    }

    [Fact]
    public async Task Registrations_racing_disposal_never_stay_pending()
    {
        for (var round = 0; round < 200; round++)
        {
            var transport = new InboxTransport();
            var inbox = new ReplyInbox(transport, "replies");
            await inbox.RegisterAsync("first", Completion(), CancellationToken.None);
            var completions = Enumerable.Range(0, 8).Select(_ => Completion()).ToArray();

            var registrations = completions
                .Select((completion, index) => Task.Run(async () =>
                {
                    try
                    {
                        await inbox.RegisterAsync($"request-{index}", completion, CancellationToken.None);
                    }
                    catch (ObjectDisposedException)
                    {
                        completion.TrySetCanceled();
                    }
                }))
                .ToArray();
            await inbox.DisposeAsync();
            await Task.WhenAll(registrations);

            await Task.WhenAny(Task.WhenAll(completions.Select(completion => completion.Task)), Task.Delay(2000));
            Assert.All(completions, completion => Assert.True(completion.Task.IsCompleted, $"round {round}"));
        }
    }

    [Fact]
    public async Task Disposal_completes_pending_operations_with_disposal_reason()
    {
        var transport = new InboxTransport();
        var inbox = new ReplyInbox(transport, "replies");
        var completion = Completion();

        await inbox.RegisterAsync("pending", completion, CancellationToken.None);
        await inbox.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => completion.Task);
    }

    private static TaskCompletionSource<TransportEnvelope> Completion()
        => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static TransportEnvelope Reply(string requestId)
        => new(
            new MessageHeaders
            {
                [HeaderNames.RequestId] = requestId,
                [HeaderNames.MessageType] = MessageType.Response.ToString()
            },
            ReadOnlyMemory<byte>.Empty);

    private sealed class EventRecordingLogWriter : ILogWriter
    {
        public List<int> Events { get; } = [];

        public void Log(LogSeverity severity, string? message, Exception? exception, params object?[] args)
        {
        }

        public void LogEvent(
            int eventId,
            LogSeverity severity,
            string? message,
            Exception? exception,
            params object?[] args)
            => Events.Add(eventId);

        public bool IsEnabled(LogSeverity severity) => true;
    }

    private sealed class InboxTransport : ISubscriptionTransport
    {
        private Func<TransportEnvelope, CancellationToken, ValueTask>? _handler;
        private int _subscribeCount;

        public TransportCapabilities Capabilities => TransportCapabilities.None;

        public int SubscribeCount => Volatile.Read(ref _subscribeCount);

        public ValueTask<ITransportSubscription> SubscribeAsync(
            string channel,
            Func<TransportEnvelope, CancellationToken, ValueTask> handler,
            SubscriptionOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _subscribeCount);
            _handler = handler;
            return ValueTask.FromResult<ITransportSubscription>(new Subscription());
        }

        public ValueTask DeliverAsync(TransportEnvelope envelope)
            => _handler!(envelope, CancellationToken.None);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class Subscription : ITransportSubscription
        {
            public ValueTask StopAcceptingAsync(CancellationToken cancellationToken = default)
                => ValueTask.CompletedTask;

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
