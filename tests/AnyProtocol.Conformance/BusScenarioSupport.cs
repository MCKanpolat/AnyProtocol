using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.DependencyInjection.Microsoft;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Serializer.TextJson;
using AnyProtocol.Storage.Abstraction;
using Microsoft.Extensions.DependencyInjection;

namespace AnyProtocol.Conformance;

public sealed class BusEvent
{
    public string Id { get; set; } = string.Empty;
}

public sealed record BusRequest(string Id, int DelayMilliseconds = 0, int Count = 0);

public sealed record BusReply(string Id);

[Channel("bus-conformance")]
public interface IBusService
{
    [Idempotent]
    ValueTask<BusReply> EchoAsync(BusRequest request, CancellationToken cancellationToken);

    ValueTask<BusReply> PublishDuringDrainAsync(BusRequest request, CancellationToken cancellationToken);

    IAsyncEnumerable<BusReply> StreamAsync(BusRequest request, CancellationToken cancellationToken);
}

/// <summary>A second contract, so that a stream can run on another channel.</summary>
[Channel("bus-conformance-feed")]
public interface IBusFeed
{
    IAsyncEnumerable<BusReply> WatchAsync(BusRequest request, CancellationToken cancellationToken);
}

/// <summary>Observes and scripts the handlers of one host.</summary>
public sealed class BusProbe
{
    public ConcurrentQueue<EventContext> Contexts { get; } = new();

    public ConcurrentQueue<string> StartedStreams { get; } = new();

    /// <summary>Holds each ended stream handler and whether its token was canceled.</summary>
    public ConcurrentDictionary<string, bool> EndedStreams { get; } = new();

    /// <summary>Scripts an event delivery. Throwing fails that attempt.</summary>
    public Func<BusEvent, Task>? OnEvent { get; set; }

    public Func<BusRequest, CancellationToken, Task>? OnRequest { get; set; }

    public ConcurrentQueue<string> Attempts { get; } = new();

    public ConcurrentQueue<string> Handled { get; } = new();

    public ConcurrentQueue<string> Requests { get; } = new();

    public ConcurrentQueue<string> CorrelationIds { get; } = new();

    public TaskCompletionSource DrainStarted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TaskCompletionSource<Exception?> DrainPublish { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public CapturingLogWriterFactory Logs { get; } = new();

    public int AttemptsFor(string id) => Attempts.Count(candidate => candidate == id);

    public int RequestsFor(string id) => Requests.Count(candidate => candidate == id);
}

public sealed class BusEventHandler(BusProbe probe) : IEventConsumer<BusEvent>
{
    public async ValueTask ConsumeAsync(BusEvent e, EventContext context, CancellationToken cancellationToken)
    {
        probe.Contexts.Enqueue(context);
        probe.Attempts.Enqueue(e.Id);
        if (probe.OnEvent is { } script)
        {
            await script(e);
        }

        probe.Handled.Enqueue(e.Id);
    }
}

public sealed class BusService(BusProbe probe, IServiceProvider services) : IBusService
{
    public async ValueTask<BusReply> EchoAsync(BusRequest request, CancellationToken cancellationToken)
    {
        probe.Requests.Enqueue(request.Id);
        if (probe.OnRequest is { } script)
        {
            await script(request, cancellationToken);
        }

        if (request.DelayMilliseconds > 0)
        {
            await Task.Delay(request.DelayMilliseconds, cancellationToken);
        }

        return new BusReply(request.Id);
    }

    public async ValueTask<BusReply> PublishDuringDrainAsync(
        BusRequest request,
        CancellationToken cancellationToken)
    {
        probe.DrainStarted.TrySetResult();
        await Task.Delay(request.DelayMilliseconds, cancellationToken);
        try
        {
            await services.GetRequiredService<IEventPublisher<BusEvent>>()
                .PublishAsync(new BusEvent { Id = "during-drain" }, cancellationToken);
            probe.DrainPublish.TrySetResult(null);
        }
        catch (Exception exception)
        {
            probe.DrainPublish.TrySetResult(exception);
        }

        return new BusReply(request.Id);
    }

    public IAsyncEnumerable<BusReply> StreamAsync(BusRequest request, CancellationToken cancellationToken)
        => BusStreams.ProduceAsync(probe, request, cancellationToken);
}

public sealed class BusFeed(BusProbe probe) : IBusFeed
{
    public IAsyncEnumerable<BusReply> WatchAsync(BusRequest request, CancellationToken cancellationToken)
        => BusStreams.ProduceAsync(probe, request, cancellationToken);
}

internal static class BusStreams
{
    /// <summary>Yields the requested items; a negative count yields nothing until canceled.</summary>
    public static async IAsyncEnumerable<BusReply> ProduceAsync(
        BusProbe probe,
        BusRequest request,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        probe.StartedStreams.Enqueue(request.Id);
        try
        {
            if (request.Count < 0)
            {
                await Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);
            }

            for (var index = 0; index < request.Count; index++)
            {
                if (request.DelayMilliseconds > 0)
                {
                    await Task.Delay(request.DelayMilliseconds, cancellationToken);
                }

                yield return new BusReply($"{request.Id}-{index}");
            }
        }
        finally
        {
            probe.EndedStreams[request.Id] = cancellationToken.IsCancellationRequested;
        }
    }
}

/// <summary>A started bus together with its container.</summary>
public sealed class BusHost : IAsyncDisposable
{
    private readonly ServiceProvider _provider;

    private BusHost(ServiceProvider provider, BusProbe probe, IMessagingProtocol transport)
    {
        _provider = provider;
        Probe = probe;
        Transport = transport;
    }

    public BusProbe Probe { get; }

    public IMessagingProtocol Transport { get; }

    public IServiceProvider Services => _provider;

    public T Get<T>() where T : notnull => _provider.GetRequiredService<T>();

    public IAnyProtocolBus Bus => Get<IAnyProtocolBus>();

    public static async Task<BusHost> StartAsync(
        IMessagingProtocol transport,
        Action<LinkBuilder> configure,
        BusProbe? probe = null,
        Action<IServiceCollection>? configureServices = null)
    {
        probe ??= new BusProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddSingleton<ILogWriterFactory>(probe.Logs);
        configureServices?.Invoke(services);
        services.AddAnyProtocol(link =>
        {
            link.UseSerializer(new TextJsonMessageSerializer());
            link.AddTransport("bus", transport);
            configure(link);
        });
        var provider = services.BuildServiceProvider();
        var host = new BusHost(provider, probe, transport);
        try
        {
            await host.Bus.StartAsync();
        }
        catch
        {
            await host.DisposeAsync();
            throw;
        }

        return host;
    }

    public ValueTask StopAsync() => Bus.StopAsync();

    public async ValueTask DisposeAsync()
    {
        try
        {
            await Bus.StopAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
        }
        catch (Exception)
        {
            // Teardown must not hide the assertion that failed.
        }

        try
        {
            await _provider.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
        }
        catch (Exception)
        {
            // Same as above.
        }
    }
}

public sealed record CapturedLog(int EventId, LogSeverity Severity, string? Message, Exception? Exception);

public sealed class CapturingLogWriterFactory : ILogWriterFactory
{
    public ConcurrentQueue<CapturedLog> Entries { get; } = new();

    public bool Contains(int eventId) => Entries.Any(entry => entry.EventId == eventId);

    public ILogWriter CreateLogWriter(string categoryName) => new Writer(this);

    public void Dispose()
    {
    }

    private sealed class Writer(CapturingLogWriterFactory owner) : ILogWriter
    {
        public void Log(LogSeverity severity, string? message, Exception? exception, params object?[] args)
            => owner.Entries.Enqueue(new CapturedLog(0, severity, message, exception));

        public void LogEvent(
            int eventId,
            LogSeverity severity,
            string? message,
            Exception? exception,
            params object?[] args)
            => owner.Entries.Enqueue(new CapturedLog(eventId, severity, message, exception));

        public bool IsEnabled(LogSeverity severity) => true;
    }
}

/// <summary>Forwards to a transport; used to observe or to disturb single capabilities.</summary>
public class DelegatingTransport(IMessagingProtocol inner) :
    ISendTransport,
    ISubscriptionTransport,
    ITransportReadiness
{
    protected IMessagingProtocol Inner { get; } = inner;

    public TransportCapabilities Capabilities => Inner.Capabilities;

    public TransportSemantics Semantics => Inner.Semantics;

    public ValueTask SendAsync(
        string channel,
        TransportEnvelope envelope,
        CancellationToken cancellationToken = default)
        => ((ISendTransport)Inner).SendAsync(channel, envelope, cancellationToken);

    public ValueTask<ITransportSubscription> SubscribeAsync(
        string channel,
        Func<TransportEnvelope, CancellationToken, ValueTask> handler,
        SubscriptionOptions? options = null,
        CancellationToken cancellationToken = default)
        => ((ISubscriptionTransport)Inner).SubscribeAsync(channel, handler, options, cancellationToken);

    public ValueTask<TransportReadinessResult> CheckReadinessAsync(
        CancellationToken cancellationToken = default)
        => ((ITransportReadiness)Inner).CheckReadinessAsync(cancellationToken);

    public virtual ValueTask DisposeAsync() => Inner.DisposeAsync();
}

/// <summary>Fails the first dead-letter publication, then lets the broker accept it.</summary>
public sealed class FlakyDeadLetterTransport(IMessagingProtocol inner, int failures)
    : DelegatingTransport(inner), IDeadLetterTransport
{
    private int _remaining = failures;

    public ValueTask SendToDeadLetterAsync(
        string channel,
        TransportEnvelope envelope,
        Exception exception,
        CancellationToken cancellationToken = default)
        => Interlocked.Decrement(ref _remaining) >= 0
            ? ValueTask.FromException(new IOException("The dead-letter channel is unavailable."))
            : ((IDeadLetterTransport)Inner).SendToDeadLetterAsync(
                channel,
                envelope,
                exception,
                cancellationToken);
}

/// <summary>
/// Puts another owner's lease in front of the first delivery of a message, the way a process that
/// crashed, or one that is still working, would leave the inbox.
/// </summary>
public sealed class ForeignLeaseStore(IMessageDeduplicationStore inner) : IMessageDeduplicationStore
{
    private readonly ConcurrentDictionary<string, bool> _seen = new(StringComparer.Ordinal);

    public ConcurrentQueue<Func<IMessageDeduplicationStore, string, Task>> NextOwners { get; } = new();

    public string Name => inner.Name;

    public async ValueTask<DeduplicationResult> TryAcquireAsync(
        string key,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        if (_seen.TryAdd(key, true) && NextOwners.TryDequeue(out var owner))
        {
            await owner(inner, key);
        }

        return await inner.TryAcquireAsync(key, leaseDuration, cancellationToken);
    }

    public ValueTask<bool> RenewAsync(
        MessageDeduplicationLease lease,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
        => inner.RenewAsync(lease, leaseDuration, cancellationToken);

    public ValueTask CompleteAsync(
        MessageDeduplicationLease lease,
        TimeSpan retention,
        CancellationToken cancellationToken = default)
        => inner.CompleteAsync(lease, retention, cancellationToken);

    public ValueTask ReleaseAsync(
        MessageDeduplicationLease lease,
        CancellationToken cancellationToken = default)
        => inner.ReleaseAsync(lease, cancellationToken);
}
