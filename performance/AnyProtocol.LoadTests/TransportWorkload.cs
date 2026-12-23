using System.Collections.Concurrent;
using AnyProtocol.Abstraction;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.LoadTests;

/// <summary>Measures a transport on its own, without the bus.</summary>
internal sealed class TransportWorkload : ILoadWorkload
{
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _pending = new();
    private readonly List<IAsyncDisposable> _subscriptions = [];
    private readonly string _channel;
    private readonly byte[] _payload;
    private readonly TimeSpan _timeout;
    private readonly ISendTransport _sender;
    private RequestReplyEngine? _requestReply;

    private TransportWorkload(LoadTestOptions options, ISendTransport sender)
    {
        _channel = $"performance.{options.Scenario}";
        _payload = LoadScenarioRunner.CreatePayload(options.PayloadBytes);
        _timeout = options.OperationTimeout;
        _sender = sender;
    }

    public static async Task<ILoadWorkload> CreateAsync(
        LoadTestOptions options,
        IMessagingProtocol transport,
        CancellationToken cancellationToken)
    {
        var sender = transport as ISendTransport ??
            throw new InvalidOperationException("Load transports must implement ISendTransport.");
        var subscriber = transport as ISubscriptionTransport ??
            throw new InvalidOperationException("Load transports must implement ISubscriptionTransport.");
        var workload = new TransportWorkload(options, sender);
        try
        {
            await workload.SubscribeAsync(options, transport, subscriber, cancellationToken);
            return workload;
        }
        catch
        {
            await workload.DisposeAsync();
            throw;
        }
    }

    private async Task SubscribeAsync(
        LoadTestOptions options,
        IMessagingProtocol transport,
        ISubscriptionTransport subscriber,
        CancellationToken cancellationToken)
    {
        if (options.Scenario == "request-reply")
        {
            _subscriptions.Add(await subscriber.SubscribeAsync(
                _channel,
                async (request, token) =>
                {
                    var headers = new MessageHeaders
                    {
                        [HeaderNames.CorrelationId] = request.Headers[HeaderNames.CorrelationId],
                        [HeaderNames.RequestId] = request.Headers[HeaderNames.RequestId],
                        [HeaderNames.MessageType] = MessageType.Response.ToString()
                    };
                    await _sender.SendAsync(
                        request.Headers[HeaderNames.ReplyTo]!,
                        new TransportEnvelope(headers, request.Body),
                        token);
                },
                new SubscriptionOptions
                {
                    ConsumerGroup = "performance-responders",
                    MaxConcurrency = options.Concurrency
                },
                cancellationToken));
            _requestReply = new RequestReplyEngine(transport);
            return;
        }

        var competing = options.Scenario == "competing-consumers";
        var subscriptionOptions = new SubscriptionOptions
        {
            ConsumerGroup = competing ? "performance-workers" : null,
            MaxConcurrency = options.Concurrency
        };
        for (var consumer = 0; consumer < (competing ? 2 : 1); consumer++)
        {
            _subscriptions.Add(await subscriber.SubscribeAsync(
                _channel,
                Handle,
                subscriptionOptions,
                cancellationToken));
        }
    }

    public async Task ExecuteAsync(CancellationToken cancellationToken)
    {
        if (_requestReply is not null)
        {
            var response = await _requestReply.RequestAsync(
                _channel,
                new TransportEnvelope(new MessageHeaders(), _payload),
                _timeout,
                cancellationToken);
            if (!response.Body.Span.SequenceEqual(_payload))
            {
                throw new InvalidDataException("Request/reply payload was corrupted.");
            }

            return;
        }

        using var operationTimeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        operationTimeout.CancelAfter(_timeout);
        var id = Guid.NewGuid().ToString("N");
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!_pending.TryAdd(id, completion))
        {
            throw new InvalidOperationException("Could not register load operation.");
        }

        try
        {
            await _sender.SendAsync(
                _channel,
                new TransportEnvelope(new MessageHeaders { [HeaderNames.MessageId] = id }, _payload),
                operationTimeout.Token);
            await completion.Task.WaitAsync(operationTimeout.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Load operation on '{_channel}' did not complete within {_timeout}.");
        }
        finally
        {
            _pending.TryRemove(id, out _);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_requestReply is not null)
        {
            await _requestReply.DisposeAsync();
        }

        foreach (var subscription in _subscriptions)
        {
            await subscription.DisposeAsync();
        }
    }

    private ValueTask Handle(TransportEnvelope envelope, CancellationToken cancellationToken)
    {
        var id = envelope.Headers[HeaderNames.MessageId];
        if (id is not null && _pending.TryRemove(id, out var completion))
        {
            completion.TrySetResult();
        }

        return ValueTask.CompletedTask;
    }
}
