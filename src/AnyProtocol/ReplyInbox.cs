using System.Collections.Concurrent;
using AnyProtocol.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol;

/// <summary>
/// Routes unary emulated replies to the operation that registered their request identifier.
/// </summary>
internal sealed class ReplyInbox : IAsyncDisposable
{
    private enum InboxState
    {
        Created,
        Starting,
        Started,
        Disposing,
        Disposed
    }

    private readonly IMessagingProtocol _transport;
    private readonly string _replyChannel;
    private readonly ILogWriter? _logger;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<TransportEnvelope>> _pending = new();
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    private ITransportSubscription? _subscription;
    private int _state;

    public ReplyInbox(IMessagingProtocol transport, string replyChannel, ILogWriter? logger = null)
    {
        _logger = logger;
        _transport = transport ?? throw new ArgumentNullException(nameof(transport));
        _replyChannel = string.IsNullOrWhiteSpace(replyChannel)
            ? throw new ArgumentException("A reply channel is required.", nameof(replyChannel))
            : replyChannel;
    }

    public async ValueTask RegisterAsync(
        string requestId,
        TaskCompletionSource<TransportEnvelope> completion,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requestId);
        ArgumentNullException.ThrowIfNull(completion);

        // Every request passes here, so a started inbox takes no lock.
        if (State == InboxState.Started)
        {
            Add(requestId, completion);

            // Disposal fails what it finds pending. A registration that it may have missed sees
            // the new state: both sides publish their write before they read the other's.
            Interlocked.MemoryBarrier();
            if (State != InboxState.Started)
            {
                Unregister(requestId, completion);
                throw new ObjectDisposedException(nameof(ReplyInbox));
            }

            return;
        }

        await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            if (State == InboxState.Created)
            {
                Volatile.Write(ref _state, (int)InboxState.Starting);
                try
                {
                    var subscriptionTransport = _transport as ISubscriptionTransport ??
                        throw new InvalidOperationException(
                            "Request/reply emulation requires an ISubscriptionTransport implementation.");
                    _subscription = await subscriptionTransport.SubscribeAsync(
                            _replyChannel,
                            HandleReplyAsync,
                            cancellationToken: cancellationToken)
                        .ConfigureAwait(false);
                    Volatile.Write(ref _state, (int)InboxState.Started);
                }
                catch
                {
                    Volatile.Write(ref _state, (int)InboxState.Created);
                    throw;
                }
            }

            if (State != InboxState.Started)
            {
                ThrowIfDisposed();
                throw new InvalidOperationException($"Reply inbox is {State}.");
            }

            Add(requestId, completion);
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private void Add(string requestId, TaskCompletionSource<TransportEnvelope> completion)
    {
        if (!_pending.TryAdd(requestId, completion))
        {
            throw new InvalidOperationException($"A request with id '{requestId}' is already pending.");
        }
    }

    public void Unregister(string requestId, TaskCompletionSource<TransportEnvelope> completion)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requestId);
        ArgumentNullException.ThrowIfNull(completion);

        ((ICollection<KeyValuePair<string, TaskCompletionSource<TransportEnvelope>>>)_pending)
            .Remove(new KeyValuePair<string, TaskCompletionSource<TransportEnvelope>>(
                requestId,
                completion));
    }

    public async ValueTask DisposeAsync()
    {
        await _lifecycleLock.WaitAsync().ConfigureAwait(false);
        try
        {
            if (State == InboxState.Disposed)
            {
                return;
            }

            Interlocked.Exchange(ref _state, (int)InboxState.Disposing);
            var disposedException = new ObjectDisposedException(nameof(ReplyInbox));
            foreach (var completion in _pending.Values)
            {
                completion.TrySetException(disposedException);
            }

            _pending.Clear();
            if (_subscription is not null)
            {
                await _subscription.DisposeAsync().ConfigureAwait(false);
                _subscription = null;
            }

            Volatile.Write(ref _state, (int)InboxState.Disposed);
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private InboxState State => (InboxState)Volatile.Read(ref _state);

    private void ThrowIfDisposed()
        => ObjectDisposedException.ThrowIf(
            State is InboxState.Disposing or InboxState.Disposed,
            this);

    private ValueTask HandleReplyAsync(TransportEnvelope envelope, CancellationToken cancellationToken)
    {
        var requestId = envelope.Headers[HeaderNames.RequestId];
        if (requestId is null)
        {
            _logger?.LogEvent(
                AnyProtocolLogEvents.ReplyDiscarded,
                LogSeverity.Warning,
                "A reply without a request id was dropped.",
                null);
        }
        else if (_pending.TryGetValue(requestId, out var completion))
        {
            completion.TrySetResult(envelope);
        }

        return ValueTask.CompletedTask;
    }
}
