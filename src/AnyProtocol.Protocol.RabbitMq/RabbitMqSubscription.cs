using AnyProtocol.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace AnyProtocol.Protocol.RabbitMq;

internal sealed class RabbitMqSubscription : ITransportSubscription
{
    private readonly IChannel _channel;
    private readonly RabbitMqMessagingProtocol _owner;
    private readonly string _sourceChannel;
    private readonly Func<TransportEnvelope, CancellationToken, ValueTask> _handler;
    private static readonly TimeSpan FirstRedeliveryDelay = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan MaxRedeliveryDelay = TimeSpan.FromSeconds(5);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationTokenSource _quiescing = new();
    private readonly SemaphoreSlim _acknowledgementGate = new(1, 1);
    private readonly List<string> _consumerTags = [];
    private readonly object _acceptingGate = new();
    private bool _accepting = true;
    private int _disposed;
    private int _consecutiveFailures;
    private volatile bool _faulted;

    internal event Action? Disposed;

    /// <summary>Whether consumption stopped although nobody asked it to.</summary>
    internal bool IsFaulted => _faulted;

    private RabbitMqSubscription(
        RabbitMqMessagingProtocol owner,
        IChannel channel,
        string sourceChannel,
        Func<TransportEnvelope, CancellationToken, ValueTask> handler)
    {
        _owner = owner;
        _channel = channel;
        _sourceChannel = sourceChannel;
        _handler = handler;
    }

    public static async ValueTask<RabbitMqSubscription> CreateAsync(
        RabbitMqMessagingProtocol owner,
        IConnection connection,
        RabbitMqProtocolOptions options,
        RabbitMqSubscriptionTopology topology,
        string sourceChannel,
        Func<TransportEnvelope, CancellationToken, ValueTask> handler,
        int maxConcurrency,
        CancellationToken cancellationToken)
    {
        var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false,
                consumerDispatchConcurrency: checked((ushort)maxConcurrency)),
            cancellationToken);
        try
        {
            await channel.ExchangeDeclareAsync(
                topology.ExchangeName,
                ExchangeType.Topic,
                durable: true,
                autoDelete: false,
                cancellationToken: cancellationToken);
            if (options.EnableDeadLetter)
            {
                await channel.ExchangeDeclareAsync(
                    topology.DeadLetterExchange,
                    ExchangeType.Topic,
                    durable: true,
                    autoDelete: false,
                    cancellationToken: cancellationToken);
                await channel.QueueDeclareAsync(
                    topology.DeadLetterQueue,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    cancellationToken: cancellationToken);
                await channel.QueueBindAsync(
                    topology.DeadLetterQueue,
                    topology.DeadLetterExchange,
                    "#",
                    cancellationToken: cancellationToken);
            }

            var declaration = await channel.QueueDeclareAsync(
                topology.QueueName ?? string.Empty,
                topology.Durable,
                topology.Exclusive,
                topology.AutoDelete,
                cancellationToken: cancellationToken);
            await channel.QueueBindAsync(
                declaration.QueueName,
                topology.ExchangeName,
                topology.RoutingKey,
                cancellationToken: cancellationToken);
            await channel.BasicQosAsync(
                prefetchSize: 0,
                prefetchCount: options.PrefetchCount,
                global: false,
                cancellationToken);

            var subscription = new RabbitMqSubscription(
                owner,
                channel,
                sourceChannel,
                handler);
            for (var index = 0; index < maxConcurrency; index++)
            {
                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += subscription.OnReceivedAsync;
                consumer.UnregisteredAsync += subscription.OnUnregisteredAsync;
                var consumerTag = await channel.BasicConsumeAsync(
                    declaration.QueueName,
                    autoAck: false,
                    consumer,
                    cancellationToken);
                subscription._consumerTags.Add(consumerTag);
            }

            return subscription;
        }
        catch
        {
            await channel.DisposeAsync();
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        lock (_acceptingGate)
        {
            _accepting = false;
        }

        await _quiescing.CancelAsync();
        await _lifetime.CancelAsync();
        if (_channel.IsOpen)
        {
            foreach (var consumerTag in _consumerTags)
            {
                await _channel.BasicCancelAsync(
                    consumerTag,
                    noWait: false,
                    CancellationToken.None);
            }

            await _channel.CloseAsync(CancellationToken.None);
        }

        await _channel.DisposeAsync();
        _lifetime.Dispose();
        Disposed?.Invoke();
    }

    public async ValueTask StopAcceptingAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        lock (_acceptingGate)
        {
            _accepting = false;
        }

        // A delivery waiting to be returned to the queue must not hold up the drain.
        await _quiescing.CancelAsync();
        foreach (var consumerTag in _consumerTags)
        {
            if (_channel.IsOpen)
            {
                await _channel.BasicCancelAsync(
                        consumerTag,
                        noWait: false,
                        CancellationToken.None)
                    .ConfigureAwait(false);
            }
        }
    }

    private async Task OnReceivedAsync(object sender, BasicDeliverEventArgs delivery)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(
            _lifetime.Token,
            delivery.CancellationToken);
        try
        {
            var envelope = RabbitMqEnvelopeMapper.FromDelivery(
                delivery.BasicProperties,
                delivery.Body);
            ValueTask handling;
            lock (_acceptingGate)
            {
                if (!_accepting)
                {
                    handling = ValueTask.FromException(
                        new MessageAdmissionRejectedException());
                }
                else
                {
                    handling = _handler(envelope, cancellation.Token);
                }
            }

            await handling;
        }
        catch (MessageAdmissionRejectedException)
        {
            await NegativeAcknowledgeIfOpenAsync(delivery.DeliveryTag);
            return;
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
        {
            await NegativeAcknowledgeIfOpenAsync(delivery.DeliveryTag);
            return;
        }
        catch (DeadLetterUnavailableException exception)
        {
            await FaultAsync(exception);
            await NegativeAcknowledgeIfOpenAsync(delivery.DeliveryTag);
            return;
        }
        catch (Exception exception)
        {
            _owner.Logger.LogEvent(
                AnyProtocolLogEvents.UnhandledMessageError,
                LogSeverity.Error,
                "RabbitMQ delivery from channel '{0}' was not processed; it returns to the queue.",
                exception,
                _sourceChannel);
            await DelayRedeliveryAsync();
            await NegativeAcknowledgeIfOpenAsync(delivery.DeliveryTag);
            return;
        }

        Interlocked.Exchange(ref _consecutiveFailures, 0);
        try
        {
            await AcknowledgeAsync(delivery.DeliveryTag, cancellation.Token);
        }
        catch (Exception exception)
        {
            _owner.Logger.LogEvent(
                AnyProtocolLogEvents.AcknowledgementRejected,
                LogSeverity.Warning,
                "RabbitMQ did not take the acknowledgement of a processed delivery from channel '{0}'; " +
                "it will be delivered again.",
                exception,
                _sourceChannel);
        }
    }

    // The transport never retries or dead-letters on its own; an immediate requeue would only spin.
    private async ValueTask DelayRedeliveryAsync()
    {
        var failures = Interlocked.Increment(ref _consecutiveFailures);
        var delay = TimeSpan.FromMilliseconds(Math.Min(
            FirstRedeliveryDelay.TotalMilliseconds * Math.Pow(2, Math.Min(failures - 1, 16)),
            MaxRedeliveryDelay.TotalMilliseconds));
        await Task.Delay(delay, _quiescing.Token)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private async ValueTask FaultAsync(Exception exception)
    {
        ReportFault(exception, "a message could not be processed or dead-lettered");
        foreach (var consumerTag in _consumerTags)
        {
            if (_channel.IsOpen)
            {
                await _channel.BasicCancelAsync(consumerTag, noWait: true, CancellationToken.None);
            }
        }
    }

    private Task OnUnregisteredAsync(object sender, ConsumerEventArgs args)
    {
        lock (_acceptingGate)
        {
            if (!_accepting)
            {
                return Task.CompletedTask;
            }
        }

        ReportFault(null, "the broker canceled the consumer");
        return Task.CompletedTask;
    }

    private void ReportFault(Exception? exception, string reason)
    {
        if (_faulted)
        {
            return;
        }

        _faulted = true;
        AnyProtocolDiagnostics.RecordTransportFailure("rabbitmq", "subscription_faulted");
        _owner.Logger.LogEvent(
            AnyProtocolLogEvents.SubscriptionFaulted,
            LogSeverity.Error,
            "RabbitMQ subscription on channel '{0}' stopped: {1}.",
            exception,
            _sourceChannel,
            reason);
    }

    private async ValueTask AcknowledgeAsync(
        ulong deliveryTag,
        CancellationToken cancellationToken)
    {
        await _acknowledgementGate.WaitAsync(cancellationToken);
        try
        {
            await _channel.BasicAckAsync(
                deliveryTag,
                multiple: false,
                cancellationToken);
        }
        finally
        {
            _acknowledgementGate.Release();
        }
    }

    private async ValueTask NegativeAcknowledgeIfOpenAsync(
        ulong deliveryTag,
        bool requeue = true)
    {
        if (!_channel.IsOpen)
        {
            return;
        }

        await _acknowledgementGate.WaitAsync();
        try
        {
            if (_channel.IsOpen)
            {
                await _channel.BasicNackAsync(
                    deliveryTag,
                    multiple: false,
                    requeue,
                    CancellationToken.None);
            }
        }
        finally
        {
            _acknowledgementGate.Release();
        }
    }
}
