using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Threading.Channels;
using AnyProtocol.Abstraction;
using AnyProtocol.Encoder.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using NetMQ;
using NetMQ.Sockets;

namespace AnyProtocol.Protocol.ZeroMq;

/// <summary>
/// Implements zero mq messaging messaging transport operations.
/// </summary>
public sealed class ZeroMqMessagingProtocol :
    ISendTransport,
    ISubscriptionTransport,
    ITransportReadiness,
    ITransportRuntimeAware
{
    // Marks a reply address that names the peer a request came from.
    private const string PeerAddressPrefix = "_anyprotocol.zeromq.";

    // Bounds how long one busy socket can keep the other one and the sends waiting.
    private const int ReceiveBatchSize = 100;

    private static readonly TimeSpan BindTimeout = TimeSpan.FromSeconds(1);

    private readonly IEnvelopeCodec _codec;
    private volatile ILogWriter _logger =
        NullLogWriterFactory.Instance.CreateLogWriter(nameof(ZeroMqMessagingProtocol));
    private readonly ZeroMqProtocolOptions _options;
    private readonly Channel<OutgoingMessage> _outbound;
    private readonly ConcurrentDictionary<string, SubscriptionSet> _subscriptions =
        new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _stopping = new();
    private readonly TaskCompletionSource _ready =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    // Wakes the socket loop, which alone may touch the sockets.
    private readonly NetMQQueue<byte> _wake = new();
    private readonly Lock _wakeGate = new();
    private bool _wakeClosed;
    private int _wakePending;
    private readonly Task _socketLoop;
    private int _disposed;

    // Owned by the socket loop: a message waiting for room in the send pipe.
    private OutgoingMessage? _unsent;

    /// <summary>
    /// Initializes a new instance of the ZeroMqMessagingProtocol class.
    /// </summary>
    /// <param name="options">The options that control the operation.</param>
    public ZeroMqMessagingProtocol(ZeroMqProtocolOptions options)
        : this(options, new BinaryEnvelopeCodec())
    {
    }

    /// <summary>
    /// Initializes a new instance of the ZeroMqMessagingProtocol class.
    /// </summary>
    /// <param name="options">The options that control the operation.</param>
    /// <param name="codec">The envelope codec.</param>
    public ZeroMqMessagingProtocol(
        ZeroMqProtocolOptions options,
        IEnvelopeCodec codec)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(codec);
        options.Validate();
        _options = options;
        _codec = codec;
        _outbound = Channel.CreateBounded<OutgoingMessage>(
            new BoundedChannelOptions(options.HighWatermark)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false
            });
        _socketLoop = Task.Factory.StartNew(
                RunSocketLoop,
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default)
            .Unwrap();
        _ready.Task.GetAwaiter().GetResult();
    }

    /// <inheritdoc />
    public void Attach(TransportRuntimeContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        _logger = context.LogWriterFactory.CreateLogWriter(nameof(ZeroMqMessagingProtocol));
    }

    /// <summary>
    /// Gets the optional transport capabilities supported by this protocol.
    /// </summary>
    /// <value>The capabilities.</value>
    public TransportCapabilities Capabilities => TransportCapabilities.CompetingConsumers;

    /// <summary>
    /// Gets the delivery and ordering guarantees provided by this protocol.
    /// </summary>
    /// <value>The semantics.</value>
    public TransportSemantics Semantics { get; } = new()
    {
        DeliveryGuarantee = TransportDeliveryGuarantee.AtMostOnce,
        Ordering = TransportOrdering.PerChannel,
        Durability = TransportDurability.Volatile,
        SupportsCompetingConsumers = true,
        SupportsBackpressure = true,
        SupportsCancellation = true
    };

    /// <summary>
    /// Sends a transport envelope to the specified logical channel.
    /// </summary>
    /// <param name="channel">The logical message channel.</param>
    /// <param name="envelope">The transport envelope to process.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async ValueTask SendAsync(
        string channel,
        TransportEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(envelope);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        byte[]? peer = null;
        if (_options.Role == ZeroMqRole.Server && TryReadPeerAddress(channel, out var address, out var replyChannel))
        {
            peer = address;
            channel = replyChannel;
        }

        var completion = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var message = new OutgoingMessage(
            peer,
            channel,
            _codec.Encode(envelope).ToArray(),
            completion,
            cancellationToken);
        await _outbound.Writer.WriteAsync(message, cancellationToken).ConfigureAwait(false);
        Wake();
        await completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Subscribes a handler to envelopes received from the specified logical channel.
    /// </summary>
    /// <param name="channel">The logical message channel.</param>
    /// <param name="handler">The callback invoked for each received message.</param>
    /// <param name="options">The options that control the operation.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task whose result contains the subscribe async.</returns>
    public ValueTask<ITransportSubscription> SubscribeAsync(
        string channel,
        Func<TransportEnvelope, CancellationToken, ValueTask> handler,
        SubscriptionOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(handler);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();
        options ??= new SubscriptionOptions();
        if (options.MaxConcurrency <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                options.MaxConcurrency,
                "MaxConcurrency must be greater than zero.");
        }

        var set = _subscriptions.GetOrAdd(channel, static _ => new SubscriptionSet());
        var subscription = new Subscription(
            channel,
            options.ConsumerGroup,
            options.MaxConcurrency,
            handler,
            RemoveSubscription,
            _logger,
            _options.SubscriptionQueueCapacity);
        set.Add(subscription);
        return ValueTask.FromResult<ITransportSubscription>(subscription);
    }

    /// <summary>
    /// Asynchronously releases resources owned by this instance.
    /// </summary>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _outbound.Writer.TryComplete();
        _stopping.Cancel();
        Interlocked.Exchange(ref _wakePending, 0);
        Wake();
        await _socketLoop.ConfigureAwait(false);

        var subscriptions = _subscriptions.Values
            .SelectMany(static set => set.RemoveAll())
            .ToArray();
        _subscriptions.Clear();
        foreach (var subscription in subscriptions)
        {
            await subscription.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Checks whether the transport is ready to handle messages without mutating application state.
    /// </summary>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task whose result contains the check readiness async.</returns>
    public ValueTask<TransportReadinessResult> CheckReadinessAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Volatile.Read(ref _disposed) != 0 || _socketLoop.IsCompleted)
        {
            return ValueTask.FromResult(
                TransportReadinessResult.NotReady("The ZeroMQ socket loop is not running."));
        }

        return ValueTask.FromResult(
            _options.Role == ZeroMqRole.Server
                ? TransportReadinessResult.Ready("The ZeroMQ server sockets are bound.")
                : TransportReadinessResult.Unknown(
                    "ZeroMQ does not provide a non-destructive peer readiness signal."));
    }

    private Task RunSocketLoop()
    {
        try
        {
            if (_options.Role == ZeroMqRole.Server)
            {
                using var router = new RouterSocket();
                using var publisher = new PublisherSocket();
                Configure(router.Options);
                Configure(publisher.Options);
                // Without it a reply that cannot be delivered would vanish without a trace.
                router.Options.RouterMandatory = true;
                Bind(router, _options.RouterEndpoint);
                Bind(publisher, _options.PublisherEndpoint);
                _ready.TrySetResult();
                Poll(publisher, router, router);
            }
            else
            {
                using var dealer = new DealerSocket();
                using var subscriber = new SubscriberSocket();
                Configure(dealer.Options);
                Configure(subscriber.Options);
                dealer.Options.Identity = Encoding.UTF8.GetBytes(
                    _options.ClientIdentity ?? Guid.NewGuid().ToString("N"));
                dealer.Connect(_options.RouterEndpoint);
                subscriber.Connect(_options.PublisherEndpoint);
                subscriber.SubscribeToAnyTopic();
                _ready.TrySetResult();
                // Replies arrive on the dealer socket, publications on the subscriber socket.
                Poll(dealer, null, dealer, subscriber);
            }
        }
        catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            AnyProtocolDiagnostics.RecordTransportFailure("zeromq", "socket_loop");
            _ready.TrySetException(exception);
            FailPending(exception);
            _logger.LogEvent(
                AnyProtocolLogEvents.ZeroMqSocketLoopFailed,
                LogSeverity.Error,
                "The ZeroMQ socket loop failed during {0}; exception type '{1}'.",
                exception,
                _options.Role,
                exception.GetType().FullName);
            if (!_stopping.IsCancellationRequested)
            {
                throw;
            }
        }
        finally
        {
            lock (_wakeGate)
            {
                _wakeClosed = true;
                _wake.Dispose();
            }

            _outbound.Writer.TryComplete();
            FailPending(new ObjectDisposedException(nameof(ZeroMqMessagingProtocol)));
        }

        return Task.CompletedTask;
    }

    // The loop never blocks: a full send pipe or a full subscription queue must not stop the
    // other direction, or handlers waiting to reply would never free the queue.
    private void Poll(NetMQSocket sender, RouterSocket? router, params NetMQSocket[] receivers)
    {
        using var poller = new NetMQPoller();
        // Runs only while something waits for room.
        var retry = new NetMQTimer(TimeSpan.FromMilliseconds(1)) { Enable = false };
        var inbound = receivers.Select(static socket => new Inbound(socket)).ToArray();

        void Advance()
        {
            if (_stopping.IsCancellationRequested)
            {
                poller.Stop();
                return;
            }

            DrainOutbound(sender, router);
            var waiting = _unsent is not null;
            foreach (var input in inbound.Where(static input => input.Backlog.Count > 0))
            {
                input.Backlog.RemoveAll(static delivery => delivery.Target.TryEnqueue(delivery.Envelope));
                if (input.Backlog.Count == 0)
                {
                    poller.Add(input.Socket);
                }
                else
                {
                    waiting = true;
                }
            }

            retry.Enable = waiting;
        }

        foreach (var input in inbound)
        {
            input.Socket.ReceiveReady += (_, _) =>
            {
                var message = new NetMQMessage();
                for (var read = 0;
                     read < ReceiveBatchSize &&
                     input.Backlog.Count == 0 &&
                     input.Socket.TryReceiveMultipartMessage(ref message);
                     read++)
                {
                    Receive(message, router is not null, input.Backlog);
                }

                if (input.Backlog.Count > 0)
                {
                    // Not reading leaves the pressure to the socket's high watermark.
                    poller.Remove(input.Socket);
                    retry.Enable = true;
                }
            };
            poller.Add(input.Socket);
        }

        _wake.ReceiveReady += (_, _) =>
        {
            while (_wake.TryDequeue(out var _, TimeSpan.Zero))
            {
            }

            // Cleared before draining, so that a send from now on wakes the loop again.
            Interlocked.Exchange(ref _wakePending, 0);
            Advance();
        };
        retry.Elapsed += (_, _) => Advance();
        poller.Add(_wake);
        poller.Add(retry);
        poller.Run();
    }

    private void Wake()
    {
        if (Interlocked.Exchange(ref _wakePending, 1) != 0)
        {
            return;
        }

        lock (_wakeGate)
        {
            if (!_wakeClosed)
            {
                _wake.Enqueue(0);
            }
        }
    }

    private void DrainOutbound(NetMQSocket socket, RouterSocket? router)
    {
        while (_unsent is not null || _outbound.Reader.TryRead(out _unsent))
        {
            var message = _unsent!;
            if (message.CancellationToken.IsCancellationRequested)
            {
                message.Completion.TrySetCanceled(message.CancellationToken);
            }
            else
            {
                try
                {
                    var frames = new NetMQMessage();
                    if (message.Peer is { } peer)
                    {
                        SendToPeer(router!, peer, message);
                    }
                    else
                    {
                        frames.Append(message.Channel);
                        frames.Append(message.Frame);
                        if (!socket.TrySendMultipartMessage(TimeSpan.Zero, frames))
                        {
                            return;
                        }
                    }

                    message.Completion.TrySetResult();
                }
                catch (Exception exception)
                {
                    message.Completion.TrySetException(exception);
                }
            }

            _unsent = null;
        }
    }

    // A reply goes to one peer. Waiting for a peer that is gone or does not read would hold back
    // the messages to everybody else, so the reply is dropped, as at-most-once delivery allows.
    private void SendToPeer(RouterSocket router, byte[] peer, OutgoingMessage message)
    {
        var frames = new NetMQMessage();
        frames.Append(peer);
        frames.Append(message.Channel);
        frames.Append(message.Frame);
        string reason;
        try
        {
            if (router.TrySendMultipartMessage(TimeSpan.Zero, frames))
            {
                return;
            }

            reason = "it does not keep up";
        }
        catch (HostUnreachableException)
        {
            reason = "it is gone";
        }

        AnyProtocolDiagnostics.RecordTransportFailure("zeromq", "reply_dropped");
        _logger.LogEvent(
            AnyProtocolLogEvents.ZeroMqReplyDropped,
            LogSeverity.Warning,
            "Dropped a ZeroMQ reply on channel '{0}' because {1}.",
            null,
            message.Channel,
            reason);
    }

    private void Receive(NetMQMessage message, bool fromRouter, List<PendingDelivery> backlog)
    {
        // A router socket puts the identity of the peer first.
        if (message.FrameCount != (fromRouter ? 3 : 2))
        {
            return;
        }

        var channel = message[message.FrameCount - 2].ConvertToString();
        try
        {
            if (!_subscriptions.TryGetValue(channel, out var subscriptions))
            {
                return;
            }

            var envelope = _codec.Decode(message[message.FrameCount - 1].ToByteArray());
            if (fromRouter && envelope.Headers[HeaderNames.ReplyTo] is { } replyTo)
            {
                envelope.Headers[HeaderNames.ReplyTo] = CreatePeerAddress(message[0].ToByteArray(), replyTo);
            }

            subscriptions.Dispatch(envelope, backlog);
        }
        catch (Exception exception)
        {
            AnyProtocolDiagnostics.RecordTransportFailure("zeromq", "decode");
            _logger.LogEvent(
                AnyProtocolLogEvents.ZeroMqDecodeFailed,
                LogSeverity.Error,
                "Failed to decode a ZeroMQ message; exception type '{0}'.",
                exception,
                exception.GetType().FullName);
        }
    }

    private static string CreatePeerAddress(byte[] peer, string channel)
        => $"{PeerAddressPrefix}{Convert.ToHexString(peer)}|{channel}";

    private static bool TryReadPeerAddress(string address, out byte[] peer, out string channel)
    {
        peer = [];
        channel = address;
        var separator = address.IndexOf('|', StringComparison.Ordinal);
        if (separator < 0 || !address.StartsWith(PeerAddressPrefix, StringComparison.Ordinal))
        {
            return false;
        }

        peer = Convert.FromHexString(address.AsSpan(PeerAddressPrefix.Length, separator - PeerAddressPrefix.Length));
        channel = address[(separator + 1)..];
        return true;
    }

    // NetMQ closes the port of a disposed socket on its own thread, so a server that is restarted
    // at once can still find its endpoint taken for a moment.
    private static void Bind(NetMQSocket socket, string endpoint)
    {
        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                socket.Bind(endpoint);
                return;
            }
            catch (AddressAlreadyInUseException) when (Stopwatch.GetElapsedTime(started) < BindTimeout)
            {
                Thread.Sleep(10);
            }
        }
    }

    private void Configure(SocketOptions options)
    {
        options.SendHighWatermark = _options.HighWatermark;
        options.ReceiveHighWatermark = _options.HighWatermark;
        options.Linger = TimeSpan.Zero;
    }

    private void RemoveSubscription(Subscription subscription)
    {
        if (_subscriptions.TryGetValue(subscription.Channel, out var set) &&
            set.Remove(subscription))
        {
            _subscriptions.TryRemove(
                new KeyValuePair<string, SubscriptionSet>(subscription.Channel, set));
        }
    }

    private void FailPending(Exception exception)
    {
        var failed = 0;
        if (_unsent is { } unsent)
        {
            _unsent = null;
            failed++;
            unsent.Completion.TrySetException(exception);
        }

        while (_outbound.Reader.TryRead(out var message))
        {
            failed++;
            message.Completion.TrySetException(exception);
        }

        if (failed != 0)
        {
            AnyProtocolDiagnostics.RecordTransportFailure("zeromq", "pending_outbound");
            _logger.LogEvent(
                AnyProtocolLogEvents.ZeroMqPendingOutboundFailed,
                LogSeverity.Error,
                "Failed {0} pending ZeroMQ outbound messages; exception type '{1}'.",
                exception,
                failed,
                exception.GetType().FullName);
        }
    }

    private sealed class Inbound(NetMQSocket socket)
    {
        public NetMQSocket Socket { get; } = socket;

        public List<PendingDelivery> Backlog { get; } = [];
    }

    private sealed record OutgoingMessage(
        byte[]? Peer,
        string Channel,
        byte[] Frame,
        TaskCompletionSource Completion,
        CancellationToken CancellationToken);

    private readonly record struct PendingDelivery(Subscription Target, TransportEnvelope Envelope);

    private sealed class SubscriptionSet
    {
        private readonly Lock _gate = new();
        private readonly List<Subscription> _items = [];
        private readonly Dictionary<string, long> _groupCounters = new(StringComparer.Ordinal);

        public void Add(Subscription subscription)
        {
            lock (_gate)
            {
                _items.Add(subscription);
            }
        }

        public bool Remove(Subscription subscription)
        {
            lock (_gate)
            {
                _items.Remove(subscription);
                return _items.Count == 0;
            }
        }

        public Subscription[] RemoveAll()
        {
            lock (_gate)
            {
                var result = _items.ToArray();
                _items.Clear();
                _groupCounters.Clear();
                return result;
            }
        }

        public void Dispatch(TransportEnvelope envelope, List<PendingDelivery> backlog)
        {
            Subscription[] selected;
            lock (_gate)
            {
                var targets = _items
                    .Where(static item => item.ConsumerGroup is null)
                    .ToList();
                foreach (var group in _items
                             .Where(static item => item.ConsumerGroup is not null)
                             .GroupBy(static item => item.ConsumerGroup!, StringComparer.Ordinal))
                {
                    _groupCounters.TryGetValue(group.Key, out var counter);
                    var members = group.ToArray();
                    targets.Add(members[(int)((ulong)counter % (uint)members.Length)]);
                    _groupCounters[group.Key] = counter + 1;
                }

                selected = targets.ToArray();
            }

            foreach (var subscription in selected)
            {
                var copy = new TransportEnvelope(
                    new MessageHeaders(envelope.Headers),
                    envelope.Body.ToArray());
                if (!subscription.TryEnqueue(copy))
                {
                    backlog.Add(new PendingDelivery(subscription, copy));
                }
            }
        }
    }

    private sealed class Subscription : ITransportSubscription
    {
        private readonly Channel<TransportEnvelope> _queue;
        private readonly CancellationTokenSource _stopping = new();
        private readonly Task[] _workers;
        private readonly Func<TransportEnvelope, CancellationToken, ValueTask> _handler;
        private readonly Action<Subscription> _remove;
        private readonly ILogWriter _logger;
        private readonly object _acceptingGate = new();
        private bool _accepting = true;
        private int _pendingAdmissions;
        private TaskCompletionSource? _admissionsDrained;
        private int _disposed;

        public Subscription(
            string channel,
            string? consumerGroup,
            int maxConcurrency,
            Func<TransportEnvelope, CancellationToken, ValueTask> handler,
            Action<Subscription> remove,
            ILogWriter logger,
            int queueCapacity)
        {
            Channel = channel;
            ConsumerGroup = consumerGroup;
            _handler = handler;
            _remove = remove;
            _logger = logger;
            _queue = System.Threading.Channels.Channel.CreateBounded<TransportEnvelope>(
                new BoundedChannelOptions(queueCapacity)
                {
                    SingleReader = maxConcurrency == 1,
                    SingleWriter = true,
                    FullMode = BoundedChannelFullMode.Wait,
                    AllowSynchronousContinuations = false
                });
            _workers = Enumerable.Range(0, maxConcurrency)
                .Select(_ => Task.Run(ConsumeAsync))
                .ToArray();
        }

        public string Channel { get; }

        public string? ConsumerGroup { get; }

        /// <summary>Returns false only while the subscription accepts messages but has no room.</summary>
        public bool TryEnqueue(TransportEnvelope envelope)
        {
            lock (_acceptingGate)
            {
                return !_accepting || _queue.Writer.TryWrite(envelope);
            }
        }

        public async ValueTask StopAcceptingAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Task? pendingAdmissions = null;
            lock (_acceptingGate)
            {
                if (!_accepting)
                {
                    return;
                }

                _accepting = false;
                if (_pendingAdmissions != 0)
                {
                    _admissionsDrained ??= new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously);
                    pendingAdmissions = _admissionsDrained.Task;
                }
            }

            _remove(this);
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

            _ = StopAcceptingAsync();
            _queue.Writer.TryComplete();
            _stopping.Cancel();
            try
            {
                await Task.WhenAll(_workers).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
            {
            }
            finally
            {
                _stopping.Dispose();
            }
        }

        private async Task ConsumeAsync()
        {
            await foreach (var envelope in _queue.Reader.ReadAllAsync(_stopping.Token)
                               .ConfigureAwait(false))
            {
                try
                {
                    if (!TryReserveAdmission())
                    {
                        break;
                    }

                    ValueTask handling;
                    try
                    {
                        handling = _handler(envelope, _stopping.Token);
                    }
                    finally
                    {
                        CompleteAdmission();
                    }

                    await handling.ConfigureAwait(false);
                }
                catch (MessageAdmissionRejectedException)
                {
                    break;
                }
                catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception exception)
                {
                    AnyProtocolDiagnostics.RecordTransportFailure("zeromq", "handler");
                    _logger.LogEvent(
                        AnyProtocolLogEvents.ZeroMqHandlerFailed,
                        LogSeverity.Error,
                        "A ZeroMQ subscription handler failed; exception type '{0}'.",
                        exception,
                        exception.GetType().FullName);
                }
            }
        }

        private bool TryReserveAdmission()
        {
            lock (_acceptingGate)
            {
                if (!_accepting)
                {
                    return false;
                }

                _pendingAdmissions++;
                return true;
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
}
