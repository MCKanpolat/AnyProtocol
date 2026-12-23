using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using AnyProtocol.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Services;

namespace AnyProtocol;

/// <summary>
/// Provides the stream engine implementation used by AnyProtocol applications.
/// </summary>
public sealed class StreamEngine : IAsyncDisposable
{
    private enum EngineState
    {
        Created,
        Starting,
        Started,
        Disposing,
        Disposed
    }

    // A consumer that is slow, but alive, grants credit at least this often.
    private static readonly TimeSpan CreditInterval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan CancelSendTimeout = TimeSpan.FromSeconds(5);

    private readonly IMessagingProtocol _transport;
    private readonly IMessageEnvelopeFactory _envelopeFactory;
    private readonly ILogWriter _logger;
    private readonly int _capacity;
    private readonly ConcurrentDictionary<string, PendingStream> _pending = new();
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly string _replyChannel = $"{ReservedChannels.StreamPrefix}{Guid.NewGuid():N}";
    private ITransportSubscription? _replySubscription;
    private int _state;

    /// <summary>
    /// Initializes a new instance of the StreamEngine class.
    /// </summary>
    /// <param name="transport">The transport.</param>
    /// <param name="capacity">
    /// How many items the consumer buffers, which is the credit the server is given.
    /// </param>
    /// <param name="envelopeFactory">The message metadata factory.</param>
    /// <param name="logWriterFactory">The logging writer factory.</param>
    public StreamEngine(
        IMessagingProtocol transport,
        int capacity = 32,
        IMessageEnvelopeFactory? envelopeFactory = null,
        ILogWriterFactory? logWriterFactory = null)
    {
        _logger = (logWriterFactory ?? NullLogWriterFactory.Instance)
            .CreateLogWriter(nameof(StreamEngine));
        _transport = transport ?? throw new ArgumentNullException(nameof(transport));
        if (capacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity));
        }

        _capacity = capacity;
        _envelopeFactory = envelopeFactory ?? DefaultMessageEnvelopeFactory.CreateDefault();
    }

    /// <summary>
    /// Performs the stream async operation.
    /// </summary>
    /// <param name="channel">The logical message channel.</param>
    /// <param name="request">The request to process.</param>
    /// <param name="timeout">The maximum time allowed for the operation.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>An asynchronous sequence of values produced by the operation.</returns>
    public async IAsyncEnumerable<TransportEnvelope> StreamAsync(
        string channel,
        TransportEnvelope request,
        TimeSpan timeout,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(request);
        if (timeout <= TimeSpan.Zero && timeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout));
        }

        ThrowIfDisposed();
        var headers = _envelopeFactory.CreateOutboundHeaders(
            MessageType.Request,
            channel,
            request.Headers[HeaderNames.Contract],
            request.Headers[HeaderNames.Method],
            request.Headers[HeaderNames.ContentType],
            request.Headers,
            replyTo: _replyChannel);
        var messageId = headers[HeaderNames.MessageId]!;
        if (string.IsNullOrWhiteSpace(headers[HeaderNames.CorrelationId]))
        {
            headers[HeaderNames.CorrelationId] = messageId;
        }
        var requestId = _envelopeFactory.CreateMessageId();
        headers[HeaderNames.RequestId] = requestId;
        headers[HeaderNames.StreamCredit] = _capacity.ToString(CultureInfo.InvariantCulture);
        // The server never sends more items than it has credit for, and one message ends the stream.
        var responses = Channel.CreateBounded<TransportEnvelope>(
            new BoundedChannelOptions(checked(_capacity + 1))
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false
            });
        var stream = new PendingStream(responses);
        using var operationCancellation =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetime.Token);
        if (timeout != Timeout.InfiniteTimeSpan)
        {
            operationCancellation.CancelAfter(timeout);
        }

        try
        {
            await StartAndRegisterAsync(requestId, stream, operationCancellation.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(StreamEngine));
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Stream '{channel}' did not start within {timeout}.");
        }

        var ended = false;
        try
        {
            try
            {
                var sendTransport = _transport as ISendTransport ??
                    throw new InvalidOperationException(
                        "Stream emulation requires an ISendTransport implementation.");
                await sendTransport.SendAsync(
                        channel,
                        new TransportEnvelope(headers, request.Body),
                        operationCancellation.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
            {
                throw new ObjectDisposedException(nameof(StreamEngine));
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"Stream '{channel}' did not complete within {timeout}.");
            }

            long expectedSequence = 0;
            var consumed = 0;
            var granted = Stopwatch.GetTimestamp();
            await using var enumerator = responses.Reader
                .ReadAllAsync(operationCancellation.Token)
                .GetAsyncEnumerator(operationCancellation.Token);
            while (true)
            {
                bool hasNext;
                try
                {
                    hasNext = await enumerator.MoveNextAsync().ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
                {
                    throw new ObjectDisposedException(nameof(StreamEngine));
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    throw new TimeoutException(
                        $"Stream '{channel}' did not complete within {timeout}.");
                }
                catch (ChannelClosedException) when (_lifetime.IsCancellationRequested)
                {
                    throw new ObjectDisposedException(nameof(StreamEngine));
                }

                if (!hasNext)
                {
                    break;
                }

                var response = enumerator.Current;
                var messageType = response.Headers.Get(
                    HeaderNames.MessageType,
                    MessageType.StreamItem);
                ended = messageType is MessageType.StreamComplete or MessageType.Fault;
                if (messageType == MessageType.StreamComplete)
                {
                    yield break;
                }

                if (messageType == MessageType.StreamItem)
                {
                    var rawSequence = response.Headers[HeaderNames.StreamSequence];
                    if (!long.TryParse(rawSequence, out var sequence) || sequence != expectedSequence)
                    {
                        throw new InvalidDataException(
                            $"Stream '{requestId}' expected sequence {expectedSequence}, " +
                            $"but received '{rawSequence ?? "<missing>"}'.");
                    }

                    expectedSequence++;
                }

                yield return response;
                if (messageType == MessageType.Fault)
                {
                    yield break;
                }

                // The consumer is back for more, so it is done with that item.
                consumed++;
                if (stream.ControlChannel is { } control &&
                    (consumed >= Math.Max(1, _capacity / 2) ||
                     Stopwatch.GetElapsedTime(granted) >= CreditInterval))
                {
                    await SendControlAsync(
                            control,
                            requestId,
                            MessageType.StreamCredit,
                            consumed,
                            operationCancellation.Token)
                        .ConfigureAwait(false);
                    consumed = 0;
                    granted = Stopwatch.GetTimestamp();
                }
            }
        }
        finally
        {
            if (_pending.TryRemove(requestId, out var pending))
            {
                pending.Items.Writer.TryComplete();
            }

            // Stops the handler of a stream that is left before its end.
            if (!ended && stream.ControlChannel is { } control)
            {
                await CancelAsync(control, requestId).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Asynchronously releases resources owned by this instance.
    /// </summary>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async ValueTask DisposeAsync()
    {
        _lifetime.Cancel();
        await _lifecycleLock.WaitAsync().ConfigureAwait(false);
        try
        {
            if (State == EngineState.Disposed)
            {
                return;
            }

            Volatile.Write(ref _state, (int)EngineState.Disposing);
            var disposedException = new ObjectDisposedException(nameof(StreamEngine));
            foreach (var stream in _pending.Values)
            {
                stream.Items.Writer.TryComplete(disposedException);
            }

            _pending.Clear();
            if (_replySubscription is not null)
            {
                await _replySubscription.DisposeAsync().ConfigureAwait(false);
                _replySubscription = null;
            }

            Volatile.Write(ref _state, (int)EngineState.Disposed);
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private EngineState State => (EngineState)Volatile.Read(ref _state);

    private async ValueTask StartAndRegisterAsync(
        string requestId,
        PendingStream stream,
        CancellationToken cancellationToken)
    {
        await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            if (State == EngineState.Created)
            {
                Volatile.Write(ref _state, (int)EngineState.Starting);
                try
                {
                    var subscriptionTransport = _transport as ISubscriptionTransport ??
                        throw new InvalidOperationException(
                            "Stream emulation requires an ISubscriptionTransport implementation.");
                    _replySubscription = await subscriptionTransport.SubscribeAsync(
                            _replyChannel,
                            HandleReplyAsync,
                            cancellationToken: cancellationToken)
                        .ConfigureAwait(false);
                    Volatile.Write(ref _state, (int)EngineState.Started);
                }
                catch
                {
                    Volatile.Write(ref _state, (int)EngineState.Created);
                    throw;
                }
            }

            if (State != EngineState.Started)
            {
                ThrowIfDisposed();
                throw new InvalidOperationException($"Stream engine is {State}.");
            }

            if (!_pending.TryAdd(requestId, stream))
            {
                throw new InvalidOperationException($"A stream with id '{requestId}' is already pending.");
            }
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private void ThrowIfDisposed()
        => ObjectDisposedException.ThrowIf(
            State is EngineState.Disposing or EngineState.Disposed,
            this);

    // Every stream of this engine shares the subscription, so it must never wait for a consumer.
    private ValueTask HandleReplyAsync(
        TransportEnvelope envelope,
        CancellationToken cancellationToken)
    {
        var requestId = envelope.Headers[HeaderNames.RequestId];
        if (requestId is null)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.ReplyDiscarded,
                LogSeverity.Warning,
                "A stream reply without a request id was dropped.",
                null);
            return ValueTask.CompletedTask;
        }

        var messageType = envelope.Headers.Get(HeaderNames.MessageType, MessageType.StreamItem);
        var control = envelope.Headers[HeaderNames.StreamControl];
        if (control?.StartsWith(ReservedChannels.ControlPrefix, StringComparison.Ordinal) != true)
        {
            control = null;
        }

        if (!_pending.TryGetValue(requestId, out var stream))
        {
            // The consumer left before it knew where to cancel, or the cancellation was lost.
            if (control is not null && messageType is MessageType.StreamOpened or MessageType.StreamItem)
            {
                _ = CancelAsync(control, requestId).AsTask();
            }

            return ValueTask.CompletedTask;
        }

        stream.ControlChannel = control ?? stream.ControlChannel;
        if (messageType != MessageType.StreamOpened && !stream.Items.Writer.TryWrite(envelope))
        {
            // Only a server that ignores its credit fills the buffer. A consumer that left has
            // already completed the channel, and completing it again changes nothing.
            stream.Items.Writer.TryComplete(
                new InvalidDataException($"Stream '{requestId}' received more items than it asked for."));
        }

        return ValueTask.CompletedTask;
    }

    private async ValueTask CancelAsync(string control, string requestId)
    {
        using var cancellation = new CancellationTokenSource(CancelSendTimeout);
        try
        {
            await SendControlAsync(control, requestId, MessageType.StreamCancel, 0, cancellation.Token)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // The server closes a stream that gets no credit, so this only takes it longer.
            _logger.LogEvent(
                AnyProtocolLogEvents.StreamDeliveryFailed,
                LogSeverity.Warning,
                "Could not cancel stream '{0}'; exception type '{1}'.",
                exception,
                requestId,
                exception.GetType().FullName);
        }
    }

    private ValueTask SendControlAsync(
        string control,
        string requestId,
        MessageType messageType,
        int credit,
        CancellationToken cancellationToken)
    {
        var headers = _envelopeFactory.CreateOutboundHeaders(messageType, control, null, null, null);
        headers[HeaderNames.RequestId] = requestId;
        if (messageType == MessageType.StreamCredit)
        {
            headers[HeaderNames.StreamCredit] = credit.ToString(CultureInfo.InvariantCulture);
        }

        // Checked when the request was sent over the same transport.
        return ((ISendTransport)_transport).SendAsync(
            control,
            new TransportEnvelope(headers, ReadOnlyMemory<byte>.Empty),
            cancellationToken);
    }

    private sealed class PendingStream(Channel<TransportEnvelope> items)
    {
        private volatile string? _controlChannel;

        public Channel<TransportEnvelope> Items { get; } = items;

        public string? ControlChannel
        {
            get => _controlChannel;
            set => _controlChannel = value;
        }
    }
}
