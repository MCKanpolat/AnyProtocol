using System.Collections.Concurrent;
using System.Globalization;
using AnyProtocol.Abstraction;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol;

/// <summary>
/// The streams this instance is serving, so that their consumers can grant credit and cancel them.
/// </summary>
internal sealed class StreamSessions
{
    private readonly ConcurrentDictionary<string, StreamSession> _sessions = new(StringComparer.Ordinal);

    public StreamSession Open(string requestId, int credit, CancellationToken cancellationToken)
    {
        var session = new StreamSession(this, requestId, credit, cancellationToken);
        _sessions[requestId] = session;
        return session;
    }

    /// <summary>Applies a message of the consumer of a stream.</summary>
    public void Apply(TransportEnvelope envelope)
    {
        // A stream that has ended has nothing left to control.
        if (envelope.Headers[HeaderNames.RequestId] is not { } requestId ||
            !_sessions.TryGetValue(requestId, out var session))
        {
            return;
        }

        var messageType = envelope.Headers.Get(HeaderNames.MessageType, MessageType.Fault);
        if (messageType == MessageType.StreamCancel)
        {
            session.Cancel();
        }
        else if (messageType == MessageType.StreamCredit &&
                 int.TryParse(
                     envelope.Headers[HeaderNames.StreamCredit],
                     NumberStyles.None,
                     CultureInfo.InvariantCulture,
                     out var credit))
        {
            session.Grant(credit);
        }
    }

    private void Close(string requestId, StreamSession session)
        => _sessions.TryRemove(new KeyValuePair<string, StreamSession>(requestId, session));

    internal sealed class StreamSession : IDisposable
    {
        private readonly StreamSessions _owner;
        private readonly string _requestId;
        private readonly CancellationTokenSource _cancellation;
        private readonly CancellationTokenSource _stopped = new();
        private readonly SemaphoreSlim _credit;
        private readonly object _gate = new();
        private bool _closed;
        private volatile bool _canceledByConsumer;

        public StreamSession(
            StreamSessions owner,
            string requestId,
            int credit,
            CancellationToken cancellationToken)
        {
            _owner = owner;
            _requestId = requestId;
            _cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            Token = _cancellation.Token;
            // Registered first, so it runs after everything else that watches the token: the
            // handler's own linked token is canceled before the stream is torn down.
            Token.Register(static source => ((CancellationTokenSource)source!).Cancel(), _stopped);
            Stopped = _stopped.Token;
            _credit = new SemaphoreSlim(credit);
        }

        /// <summary>Canceled with the dispatch, or when the consumer cancels the stream.</summary>
        public CancellationToken Token { get; }

        /// <summary>Ends the waits and sends of the stream once <see cref="Token"/> is canceled.</summary>
        public CancellationToken Stopped { get; }

        public bool CanceledByConsumer => _canceledByConsumer;

        /// <summary>Takes the credit for one item; false when none was granted in time.</summary>
        public Task<bool> WaitForCreditAsync(TimeSpan timeout) => _credit.WaitAsync(timeout, Stopped);

        public void Grant(int credit)
        {
            lock (_gate)
            {
                var room = int.MaxValue - _credit.CurrentCount;
                if (!_closed && credit > 0 && room > 0)
                {
                    _credit.Release(Math.Min(credit, room));
                }
            }
        }

        public void Cancel()
        {
            lock (_gate)
            {
                if (_closed)
                {
                    return;
                }

                _canceledByConsumer = true;
                // The handler's callbacks must not run on the thread that reads control messages.
                _ = _cancellation.CancelAsync();
            }
        }

        public void Dispose()
        {
            _owner.Close(_requestId, this);
            lock (_gate)
            {
                _closed = true;
                _cancellation.Dispose();
                _stopped.Dispose();
            }
        }
    }
}
