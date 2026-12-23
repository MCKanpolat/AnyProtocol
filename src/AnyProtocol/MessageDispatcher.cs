using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.DependencyInjection.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Serializer.Abstraction;
using AnyProtocol.Services;
using AnyProtocol.Storage.Abstraction;

namespace AnyProtocol;

/// <summary>
/// Composes the request, stream, event, and fault dispatch paths.
/// </summary>
public sealed class MessageDispatcher
{
    private readonly RequestMessageDispatcher _requestDispatcher;
    private readonly StreamMessageDispatcher _streamDispatcher;
    private readonly EventMessageDispatcher _eventDispatcher;
    private readonly FaultMessageSender _faultMessageSender;
    private readonly OneWayDeliveryExecutor _oneWayDelivery;
    private readonly LargePayloadMaterializer _payloadMaterializer;
    private readonly LargePayloadOffloader _payloadOffloader;

    /// <summary>
    /// Initializes a new instance of the MessageDispatcher class.
    /// </summary>
    /// <param name="resolverFactory">The resolver factory.</param>
    /// <param name="serializer">The serializer.</param>
    /// <param name="filters">The filters.</param>
    /// <param name="errorHandlers">The error handlers.</param>
    /// <param name="envelopeFactory">The message metadata factory.</param>
    /// <param name="logWriterFactory">The logging writer factory.</param>
    /// <param name="payloadMaterializer">The optional inbound payload processor.</param>
    /// <param name="payloadOffloader">The optional outbound payload processor.</param>
    public MessageDispatcher(
        IDependencyResolverFactory resolverFactory,
        IMessageSerializer serializer,
        IEnumerable<IMessageFilter>? filters = null,
        IEnumerable<IErrorHandler>? errorHandlers = null,
        IMessageEnvelopeFactory? envelopeFactory = null,
        ILogWriterFactory? logWriterFactory = null,
        LargePayloadMaterializer? payloadMaterializer = null,
        LargePayloadOffloader? payloadOffloader = null,
        TimeSpan deadlineTolerance = default)
    {
        ArgumentNullException.ThrowIfNull(resolverFactory);
        ArgumentNullException.ThrowIfNull(serializer);

        var configuredFilters = (filters ?? []).ToArray();
        var messageEnvelopeFactory = envelopeFactory ??
                                     DefaultMessageEnvelopeFactory.CreateDefault();
        var stores = new LargePayloadStoreRegistry([]);
        var offloader = payloadOffloader ?? new LargePayloadOffloader(null, stores);
        var replyMessageSender = new ReplyMessageSender(serializer, messageEnvelopeFactory, offloader);
        var handlerInvoker = new HandlerInvoker();
        _faultMessageSender = new FaultMessageSender(
            serializer,
            messageEnvelopeFactory,
            errorHandlers ?? [],
            logWriterFactory ?? NullLogWriterFactory.Instance);
        _oneWayDelivery = new OneWayDeliveryExecutor(
            _faultMessageSender,
            logWriterFactory ?? NullLogWriterFactory.Instance);
        var deadlines = new DeadlineCancellationFactory(
            messageEnvelopeFactory,
            deadlineTolerance,
            logWriterFactory ?? NullLogWriterFactory.Instance);
        _requestDispatcher = new RequestMessageDispatcher(
            resolverFactory,
            serializer,
            configuredFilters,
            handlerInvoker,
            replyMessageSender,
            _faultMessageSender,
            deadlines);
        _streamDispatcher = new StreamMessageDispatcher(
            resolverFactory,
            serializer,
            messageEnvelopeFactory,
            configuredFilters,
            deadlines,
            handlerInvoker,
            _faultMessageSender);
        _eventDispatcher = new EventMessageDispatcher(
            resolverFactory,
            serializer,
            configuredFilters,
            handlerInvoker);
        _payloadMaterializer = payloadMaterializer ?? new LargePayloadMaterializer(
            new LargePayloadStoreRegistry([]),
            new DefaultDateTimeProvider());
        _payloadOffloader = offloader;
    }

    /// <summary>
    /// Dispatches a message for a host whose caller waits for the outcome. A failed one-way message
    /// is attempted once and then replied to or dead-lettered.
    /// </summary>
    /// <param name="registration">The registration.</param>
    /// <param name="method">The method.</param>
    /// <param name="envelope">The transport envelope to process.</param>
    /// <param name="transport">The transport.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <param name="protocol">The protocol registration key.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public ValueTask DispatchAsync(
        ServerRegistration registration,
        ContractMethodDescriptor method,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        CancellationToken cancellationToken = default,
        ProtocolKey? protocol = null)
        => DispatchAsync(
            registration,
            method,
            envelope,
            transport,
            retryInProcess: false,
            CancellationToken.None,
            cancellationToken,
            protocol);

    /// <summary>Dispatches a message received by a subscription of the bus.</summary>
    internal ValueTask DeliverAsync(
        ServerRegistration registration,
        ContractMethodDescriptor method,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        CancellationToken stopRetrying,
        CancellationToken cancellationToken,
        ProtocolKey? protocol)
        => DispatchAsync(
            registration,
            method,
            envelope,
            transport,
            retryInProcess: true,
            stopRetrying,
            cancellationToken,
            protocol);

    private async ValueTask DispatchAsync(
        ServerRegistration registration,
        ContractMethodDescriptor method,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        bool retryInProcess,
        CancellationToken stopRetrying,
        CancellationToken cancellationToken,
        ProtocolKey? protocol)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentNullException.ThrowIfNull(method);
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(transport);

        if (IsOneWay(envelope))
        {
            await _oneWayDelivery.ExecuteAsync(
                    new OneWayDelivery(
                        envelope,
                        transport,
                        method.Channel,
                        method.ContractName,
                        method,
                        protocol?.Value ?? registration.TransportName),
                    registration.Delivery,
                    async (attempt, token) =>
                    {
                        var payload = await _payloadMaterializer.MaterializeAsync(attempt, token)
                            .ConfigureAwait(false);
                        await _requestDispatcher.HandleAsync(
                                registration,
                                method,
                                payload,
                                transport,
                                stopRetrying,
                                token,
                                protocol)
                            .ConfigureAwait(false);
                    },
                    retryInProcess,
                    stopRetrying,
                    cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        TransportEnvelope materialized;
        try
        {
            materialized = await _payloadMaterializer.MaterializeAsync(envelope, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (LargePayloadException exception)
        {
            await _faultMessageSender.SendAsync(
                    envelope,
                    method,
                    transport,
                    exception,
                    cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        await _requestDispatcher.DispatchAsync(
            registration,
            method,
            materialized,
            transport,
            stopRetrying,
            cancellationToken,
            protocol).ConfigureAwait(false);
    }

    private static bool IsOneWay(TransportEnvelope envelope)
        => envelope.Headers.Get(HeaderNames.MessageType, MessageType.Request) == MessageType.Event;

    internal async ValueTask<DispatchInvocationResult> InvokeAsync(
        ServerRegistration registration,
        ContractMethodDescriptor method,
        TransportEnvelope envelope,
        CancellationToken cancellationToken = default,
        ProtocolKey? protocol = null)
    {
        TransportEnvelope materialized;
        try
        {
            materialized = await _payloadMaterializer.MaterializeAsync(envelope, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (LargePayloadException exception)
        {
            return new DispatchInvocationResult(null, FaultMessageSender.CreateFault(exception));
        }
        return await _requestDispatcher.InvokeAsync(
            registration,
            method,
            materialized,
            cancellationToken,
            protocol).ConfigureAwait(false);
    }

    /// <summary>
    /// Performs the dispatch stream async operation.
    /// </summary>
    /// <param name="registration">The registration.</param>
    /// <param name="method">The method.</param>
    /// <param name="envelope">The transport envelope to process.</param>
    /// <param name="transport">The transport.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <param name="protocol">The protocol registration key.</param>
    /// <returns>An asynchronous sequence of values produced by the operation.</returns>
    public async IAsyncEnumerable<TransportEnvelope> DispatchStreamAsync(
        ServerRegistration registration,
        ContractMethodDescriptor method,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default,
        ProtocolKey? protocol = null)
    {
        TransportEnvelope? materialized = null;
        TransportEnvelope? materializationFault = null;
        try
        {
            materialized = await _payloadMaterializer.MaterializeAsync(envelope, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (LargePayloadException exception)
        {
            materializationFault = await _faultMessageSender.CreateStreamFaultAsync(
                    envelope,
                    method,
                    exception,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        if (materializationFault is not null)
        {
            yield return materializationFault;
            yield break;
        }

        long totalBytes = 0;
        await foreach (var item in _streamDispatcher.DispatchAsync(
            registration,
            method,
            materialized!,
            transport,
            cancellationToken,
            protocol).ConfigureAwait(false))
        {
            totalBytes += item.Body.Length;
            if (_payloadOffloader.Policy is { } policy &&
                totalBytes > policy.MaxStoredPayloadBytes)
            {
                throw new LargePayloadException(
                    LargePayloadFailureCodes.TooLarge,
                    $"The stream exceeded its configured total serialized size of " +
                    $"{policy.MaxStoredPayloadBytes} bytes.");
            }

            yield return await _payloadOffloader.OffloadAsync(item, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Settles a message no handler is registered for: a waiting caller gets a fault, and a one-way
    /// message is dead-lettered where the transport can.
    /// </summary>
    /// <param name="envelope">The transport envelope to process.</param>
    /// <param name="transport">The transport.</param>
    /// <param name="message">The message payload or description.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public ValueTask DispatchRoutingFaultAsync(
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        string message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        var failure = new AnyProtocolFaultException(new FaultMessage("route_not_found", message));
        var channel = envelope.Headers[HeaderNames.Channel];
        return IsOneWay(envelope) && !string.IsNullOrWhiteSpace(channel)
            ? _oneWayDelivery.CompleteFailedAsync(
                new OneWayDelivery(
                    envelope,
                    transport,
                    channel,
                    envelope.Headers[HeaderNames.Contract] ?? "unknown",
                    Method: null,
                    "unknown"),
                new DeliveryPolicy(),
                failure,
                attempts: 1,
                cancellationToken)
            : _faultMessageSender.SendAsync(envelope, method: null, transport, failure, cancellationToken);
    }

    /// <summary>
    /// Dispatches an event for a host whose caller waits for the outcome. A failed event is
    /// attempted once and then replied to or dead-lettered.
    /// </summary>
    /// <param name="registration">The registration.</param>
    /// <param name="envelope">The transport envelope to process.</param>
    /// <param name="transport">The transport.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public ValueTask DispatchEventAsync(
        EventRegistration registration,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        CancellationToken cancellationToken = default)
        => DispatchEventAsync(
            registration,
            envelope,
            transport,
            retryInProcess: false,
            CancellationToken.None,
            cancellationToken);

    /// <summary>Dispatches an event received by a subscription of the bus.</summary>
    internal ValueTask DeliverEventAsync(
        EventRegistration registration,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        CancellationToken stopRetrying,
        CancellationToken cancellationToken)
        => DispatchEventAsync(
            registration,
            envelope,
            transport,
            retryInProcess: true,
            stopRetrying,
            cancellationToken);

    private ValueTask DispatchEventAsync(
        EventRegistration registration,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        bool retryInProcess,
        CancellationToken stopRetrying,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(transport);
        return _oneWayDelivery.ExecuteAsync(
            new OneWayDelivery(
                envelope,
                transport,
                registration.Channel,
                registration.EventType.FullName ?? registration.EventType.Name,
                Method: null,
                registration.TransportName),
            registration.Delivery,
            async (attempt, token) =>
            {
                var payload = await _payloadMaterializer.MaterializeAsync(attempt, token).ConfigureAwait(false);
                await _eventDispatcher.HandleAsync(registration, payload, transport, stopRetrying, token)
                    .ConfigureAwait(false);
            },
            retryInProcess,
            stopRetrying,
            cancellationToken);
    }
}
