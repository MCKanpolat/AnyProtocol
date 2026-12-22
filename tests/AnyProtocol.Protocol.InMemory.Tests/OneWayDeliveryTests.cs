using System.Collections.Concurrent;
using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Storage.Abstraction;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace AnyProtocol.Protocol.InMemory.Tests;

public sealed class OneWayDeliveryTests
{
    private const string EventChannel = "anyprotocol.event.bus-event";

    private static readonly DeliveryPolicy Fast = new()
    {
        InitialDelay = TimeSpan.FromMilliseconds(1),
        MaxDelay = TimeSpan.FromMilliseconds(5)
    };

    [Fact]
    public async Task Permanent_failure_is_dead_lettered_without_a_retry()
    {
        var transport = new DeadLetterRecordingTransport();
        await using var host = await StartConsumerAsync(transport);
        host.Probe.OnEvent = _ => throw new AnyProtocolValidationException(
            new FaultMessage("validation_failed", "invalid"));

        await PublishAsync(host, "permanent");
        var deadLetter = await transport.NextDeadLetterAsync();

        Assert.Equal(1, host.Probe.AttemptsFor("permanent"));
        Assert.Equal("1", deadLetter.Headers[HeaderNames.DeadLetterAttempts]);
    }

    [Fact]
    public async Task Exhausted_failure_reports_the_attempts_and_tells_error_handlers_once()
    {
        var transport = new DeadLetterRecordingTransport();
        var errors = new CountingErrorHandler();
        await using var host = await StartConsumerAsync(
            transport,
            configureServices: services => services.AddSingleton<IErrorHandler>(errors));
        host.Probe.OnEvent = _ => throw new IOException("still failing");

        await PublishAsync(host, "exhausted");
        var deadLetter = await transport.NextDeadLetterAsync();

        Assert.Equal(5, host.Probe.AttemptsFor("exhausted"));
        Assert.Equal("5", deadLetter.Headers[HeaderNames.DeadLetterAttempts]);
        Assert.Equal(1, errors.Count);
        Assert.True(host.Probe.Logs.Contains(1100), "the retry was not logged");
        Assert.True(host.Probe.Logs.Contains(1400), "the dead letter was not logged");
    }

    [Fact]
    public async Task Each_attempt_starts_from_the_delivered_headers()
    {
        var transport = new DeadLetterRecordingTransport();
        var filter = new HeaderMutatingFilter();
        await using var host = await StartConsumerAsync(
            transport,
            configure: link => link.AddServerFilter(filter));
        host.Probe.OnEvent = _ => host.Probe.AttemptsFor("headers") < 3
            ? throw new IOException("transient")
            : Task.CompletedTask;

        await PublishAsync(host, "headers");
        await EventuallyAsync(() => host.Probe.Handled.Contains("headers"));

        Assert.Equal([null, null, null], filter.Seen);
    }

    [Fact]
    public async Task Discard_policy_drops_the_message_without_a_dead_letter()
    {
        var transport = new DeadLetterRecordingTransport();
        await using var host = await StartConsumerAsync(
            transport,
            Fast with { MaxAttempts = 2, DiscardFailedMessages = true });
        host.Probe.OnEvent = e => e.Id == "discarded" ? throw new IOException("failing") : Task.CompletedTask;

        await PublishAsync(host, "discarded");
        await PublishAsync(host, "next");
        await EventuallyAsync(() => host.Probe.Handled.Contains("next"));

        Assert.Equal(2, host.Probe.AttemptsFor("discarded"));
        Assert.Empty(transport.DeadLetters);
        Assert.True(host.Probe.Logs.Contains(1600), "the dropped message was not logged");
    }

    [Fact]
    public async Task Unroutable_one_way_message_is_dead_lettered()
    {
        var transport = new DeadLetterRecordingTransport();
        await using var host = await BusHost.StartAsync(
            transport,
            link => link.AddServer<IBusService, BusService>(options => options.UseTransport("bus")));
        var method = new ContractDescriptorFactory()
            .CreateRuntimeCompatible(typeof(IBusService))
            .Methods.Single(candidate => candidate.MethodName == nameof(IBusService.EchoAsync));

        await transport.SendAsync(
            method.Channel,
            new TransportEnvelope(
                new MessageHeaders
                {
                    [HeaderNames.MessageType] = nameof(MessageType.Event),
                    [HeaderNames.Channel] = method.Channel,
                    [HeaderNames.Contract] = method.ContractName,
                    [HeaderNames.Method] = "RemovedMethod"
                },
                new byte[] { 1 }));
        var deadLetter = await transport.NextDeadLetterAsync();

        Assert.Equal("RemovedMethod", deadLetter.Headers[HeaderNames.Method]);
    }

    [Fact]
    public async Task Shutdown_ends_a_backoff_and_leaves_the_message_unacknowledged()
    {
        var transport = new DeadLetterRecordingTransport();
        var slow = new DeliveryPolicy
        {
            InitialDelay = TimeSpan.FromMinutes(1),
            MaxDelay = TimeSpan.FromMinutes(1)
        };
        await using var host = await StartConsumerAsync(transport, slow);
        host.Probe.OnEvent = _ => throw new IOException("transient");
        await PublishAsync(host, "waiting");
        await EventuallyAsync(() => host.Probe.AttemptsFor("waiting") == 1);

        await host.StopAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Empty(transport.DeadLetters);
        Assert.Empty(host.Probe.Handled);
    }

    [Fact]
    public async Task Host_invoked_dispatch_attempts_once_because_its_caller_is_waiting()
    {
        var transport = new DeadLetterRecordingTransport();
        await using var host = await StartConsumerAsync(transport);
        host.Probe.OnEvent = _ => throw new IOException("transient");
        var registration = host.Get<RuntimePlan>().EventRegistrations.Single();

        await host.Get<MessageDispatcher>().DispatchEventAsync(
            registration,
            new TransportEnvelope(
                new MessageHeaders { [HeaderNames.MessageType] = nameof(MessageType.Event) },
                """{"id":"hosted"}"""u8.ToArray()),
            transport);

        Assert.Equal(1, host.Probe.Attempts.Count);
        Assert.Single(transport.DeadLetters);
    }

    [Fact]
    public async Task Dead_lettered_large_payload_keeps_its_reference_and_can_be_replayed()
    {
        var transport = new DeadLetterRecordingTransport();
        var store = new MemoryPayloadStore();
        await using var host = await StartConsumerAsync(
            transport,
            configure: link => link.UseLargePayloadOffload(options =>
            {
                options.StoreName = store.Name;
                options.MaxInlinePayloadBytes = 32;
                options.MaxStoredPayloadBytes = 4096;
                options.TimeToLive = TimeSpan.FromMinutes(5);
            }),
            configureServices: services => services.AddSingleton<ILargePayloadStore>(store));
        var id = new string('x', 200);
        var reject = true;
        host.Probe.OnEvent = _ => reject
            ? throw new AnyProtocolValidationException(new FaultMessage("validation_failed", "invalid"))
            : Task.CompletedTask;

        await PublishAsync(host, id);
        var deadLetter = await transport.NextDeadLetterAsync();

        Assert.Equal("stored", deadLetter.Headers[HeaderNames.PayloadMode]);
        Assert.NotNull(deadLetter.Headers[HeaderNames.PayloadKey]);
        Assert.Empty(deadLetter.Body.ToArray());

        reject = false;
        var replayed = new DeadLetterEnvelopeFactory().Create(EventChannel, deadLetter, new IOException());
        await transport.SendAsync(
            EventChannel,
            new TransportEnvelope(new MessageHeaders(replayed.Headers), replayed.Body));

        await EventuallyAsync(() => host.Probe.Handled.Contains(id));
    }

    private static Task<BusHost> StartConsumerAsync(
        DeadLetterRecordingTransport transport,
        DeliveryPolicy? policy = null,
        Action<LinkBuilder>? configure = null,
        Action<IServiceCollection>? configureServices = null)
        => BusHost.StartAsync(
            transport,
            link =>
            {
                link.AddEventHandler<BusEvent, BusEventHandler>(
                    options => options.UseTransport("bus").WithDelivery(policy ?? Fast));
                configure?.Invoke(link);
            },
            configureServices: configureServices);

    private static ValueTask PublishAsync(BusHost host, string id)
        => host.Get<IEventPublisher<BusEvent>>().PublishAsync(new BusEvent { Id = id });

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        var started = System.Diagnostics.Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(started.Elapsed < TimeSpan.FromSeconds(10), "Timed out.");
            await Task.Delay(10);
        }
    }

    private sealed class DeadLetterRecordingTransport()
        : DelegatingTransport(new InMemoryMessagingProtocol()), IDeadLetterTransport
    {
        public ConcurrentQueue<TransportEnvelope> DeadLetters { get; } = new();

        public ValueTask SendToDeadLetterAsync(
            string channel,
            TransportEnvelope envelope,
            Exception exception,
            CancellationToken cancellationToken = default)
        {
            DeadLetters.Enqueue(envelope);
            return ValueTask.CompletedTask;
        }

        public async Task<TransportEnvelope> NextDeadLetterAsync()
        {
            await EventuallyAsync(() => !DeadLetters.IsEmpty);
            return DeadLetters.First();
        }
    }

    private sealed class CountingErrorHandler : IErrorHandler
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public ValueTask HandleAsync(ErrorContext context)
        {
            Interlocked.Increment(ref _count);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class HeaderMutatingFilter : IMessageFilter
    {
        public ConcurrentQueue<string?> Seen { get; } = new();

        public ValueTask InvokeAsync(IMessageContext context, MessageFilterDelegate next)
        {
            Seen.Enqueue(context.Headers["x-attempt-mark"]);
            context.Headers["x-attempt-mark"] = "set";
            return next(context);
        }
    }

    private sealed class MemoryPayloadStore : ILargePayloadStore
    {
        private readonly ConcurrentDictionary<string, (byte[] Body, DateTimeOffset ExpiresAt)> _entries = new();

        public string Name => "memory";

        public ValueTask<StoredPayloadReference> StoreAsync(
            string messageId,
            ReadOnlyMemory<byte> payload,
            PayloadWriteOptions options,
            CancellationToken cancellationToken = default)
        {
            var entry = _entries.GetOrAdd(
                messageId,
                _ => (payload.ToArray(), DateTimeOffset.UtcNow.Add(options.TimeToLive)));
            return ValueTask.FromResult(
                new StoredPayloadReference(Name, messageId, entry.Body.Length, options.Sha256, entry.ExpiresAt));
        }

        public ValueTask<ReadOnlyMemory<byte>> LoadAsync(
            StoredPayloadReference reference,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult<ReadOnlyMemory<byte>>(_entries[reference.Key].Body);

        public ValueTask DeleteAsync(
            StoredPayloadReference reference,
            CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;
    }
}
