using AnyProtocol.Abstraction;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.Protocol.Kafka;

/// <summary>One subscription: a set of supervised consumers that share a group and a handler.</summary>
internal sealed class KafkaSubscription : ITransportSubscription
{
    private readonly Func<TransportEnvelope, CancellationToken, ValueTask> _handler;
    private readonly CancellationTokenSource _stopping = new();
    private readonly CancellationTokenSource _quiescing = new();
    private readonly object _acceptingGate = new();
    private readonly TaskCompletionSource _assigned =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly KafkaConsumerWorker[] _workers;
    private Task[] _running = [];
    private bool _accepting = true;
    private int _pendingAdmissions;
    private TaskCompletionSource? _admissionsDrained;
    private int _disposed;

    public KafkaSubscription(
        KafkaMessagingProtocol owner,
        string topic,
        string group,
        Func<TransportEnvelope, CancellationToken, ValueTask> handler,
        int workerCount,
        bool replyTopic)
    {
        Owner = owner;
        Topic = topic;
        Group = group;
        ReplyTopic = replyTopic;
        _handler = handler;
        _workers = Enumerable.Range(0, workerCount)
            .Select(_ => new KafkaConsumerWorker(this))
            .ToArray();
    }

    public event Action? Disposed;

    public KafkaMessagingProtocol Owner { get; }

    public string Topic { get; }

    public string Group { get; }

    public bool ReplyTopic { get; }

    /// <summary>Gets whether a consumer stopped although nobody asked it to.</summary>
    public bool IsFaulted => _workers.Any(static worker => worker.IsFaulted);

    /// <summary>Gets whether any consumer of the subscription ever received an assignment.</summary>
    public bool IsStarted => _assigned.Task.IsCompletedSuccessfully;

    /// <summary>Signaled when the running handlers must end.</summary>
    public CancellationToken Stopping => _stopping.Token;

    /// <summary>Signaled when no further message may be taken.</summary>
    public CancellationToken Quiescing => _quiescing.Token;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _running = _workers
            .Select(worker => Task.Run(worker.RunAsync, CancellationToken.None))
            .ToArray();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _stopping.Token);
        timeout.CancelAfter(Owner.Options.SubscriptionStartupTimeout);
        try
        {
            await _assigned.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Kafka subscription for topic '{Topic}' was not assigned within " +
                $"{Owner.Options.SubscriptionStartupTimeout}.");
        }
    }

    public void OnAssigned() => _assigned.TrySetResult();

    public void FailStartup(Exception exception) => _assigned.TrySetException(exception);

    /// <summary>
    /// Hands a message to the handler unless the subscription stopped accepting. The returned task
    /// runs on the thread pool, so that the consumer keeps polling even when the handler blocks.
    /// </summary>
    public Task? TryDispatch(TransportEnvelope envelope)
    {
        lock (_acceptingGate)
        {
            if (!_accepting)
            {
                return null;
            }

            _pendingAdmissions++;
        }

        return Task.Run(
            () =>
            {
                try
                {
                    return _handler(envelope, _stopping.Token).AsTask();
                }
                finally
                {
                    CompleteAdmission();
                }
            },
            CancellationToken.None);
    }

    public async ValueTask StopAcceptingAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        // A backoff before rereading a message must not hold up the drain.
        await _quiescing.CancelAsync().ConfigureAwait(false);
        Task? pendingAdmissions = null;
        lock (_acceptingGate)
        {
            _accepting = false;
            if (_pendingAdmissions != 0)
            {
                _admissionsDrained ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                pendingAdmissions = _admissionsDrained.Task;
            }
        }

        if (pendingAdmissions is not null)
        {
            await pendingAdmissions.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _quiescing.CancelAsync().ConfigureAwait(false);
        await _stopping.CancelAsync().ConfigureAwait(false);
        try
        {
            await Task.WhenAll(_running).ConfigureAwait(false);
        }
        finally
        {
            _stopping.Dispose();
            Disposed?.Invoke();
        }
    }

    private void CompleteAdmission()
    {
        lock (_acceptingGate)
        {
            _pendingAdmissions--;
            if (!_accepting && _pendingAdmissions == 0)
            {
                _admissionsDrained?.TrySetResult();
            }
        }
    }
}
