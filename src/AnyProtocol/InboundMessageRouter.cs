using System.Globalization;
using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol;

/// <summary>
/// Routes an admitted transport callback to the matching request, stream, or event dispatcher.
/// </summary>
internal sealed class InboundMessageRouter
{
    private readonly MessageDispatcher _dispatcher;
    private readonly IRequestAdmission _admission;
    private readonly ILogWriter _logger;
    private readonly StreamSessions _streams = new();

    public InboundMessageRouter(
        MessageDispatcher dispatcher,
        IRequestAdmission admission,
        ILogWriter logger)
    {
        _dispatcher = dispatcher ?? throw new ArgumentNullException(nameof(dispatcher));
        _admission = admission ?? throw new ArgumentNullException(nameof(admission));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        StreamControlChannel = dispatcher.CreateStreamControlChannel();
    }

    /// <summary>
    /// The channel on which this instance takes the credit and cancellation of its streams.
    /// </summary>
    public string StreamControlChannel { get; }

    /// <summary>
    /// Takes a message of a stream's consumer. It needs no admission, because the streams a
    /// draining bus still serves depend on their credit.
    /// </summary>
    public ValueTask RouteStreamControlAsync(TransportEnvelope envelope)
    {
        _streams.Apply(envelope);
        return ValueTask.CompletedTask;
    }

    public async ValueTask RouteRpcAsync(
        InboundRpcSubscriptionPlan subscription,
        TransportEnvelope envelope,
        CancellationToken callbackCancellation,
        CancellationToken runCancellation,
        CancellationToken draining)
    {
        var admissionLease = _admission.TryEnter();
        if (admissionLease is null)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.RoutingFailed,
                LogSeverity.Warning,
                "Rejected message on '{0}' because the bus is draining.",
                null,
                subscription.Channel);
            throw new MessageAdmissionRejectedException();
        }

        using (admissionLease)
        using (var linkedCancellation = CancellationTokenSource.CreateLinkedTokenSource(
                   callbackCancellation,
                   runCancellation))
        {
            var dispatchCancellation = linkedCancellation.Token;
            var contractName = envelope.Headers[HeaderNames.Contract];
            var methodName = envelope.Headers[HeaderNames.Method];
            if (!subscription.TryGetRoute(contractName, methodName, out var route))
            {
                await _dispatcher.DispatchRoutingFaultAsync(
                        envelope,
                        subscription.Transport,
                        $"No handler is registered for '{contractName}.{methodName}'.",
                        dispatchCancellation)
                    .ConfigureAwait(false);
                return;
            }

            if (route.Method.Operation == ContractOperation.Stream)
            {
                await RouteStreamAsync(
                        subscription,
                        route,
                        envelope,
                        dispatchCancellation,
                        callbackCancellation,
                        runCancellation)
                    .ConfigureAwait(false);
                return;
            }

            await _dispatcher.DeliverAsync(
                    route.Registration,
                    route.Method,
                    envelope,
                    subscription.Transport,
                    draining,
                    dispatchCancellation,
                    route.Protocol)
                .ConfigureAwait(false);
        }
    }

    public ValueTask RouteEventAsync(
        InboundEventSubscriptionPlan subscription,
        TransportEnvelope envelope,
        CancellationToken callbackCancellation,
        CancellationToken runCancellation,
        CancellationToken draining)
    {
        var admissionLease = _admission.TryEnter();
        if (admissionLease is null)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.RoutingFailed,
                LogSeverity.Warning,
                "Rejected event on '{0}' because the bus is draining.",
                null,
                subscription.Plan.Registration.Channel);
            return ValueTask.FromException(new MessageAdmissionRejectedException());
        }

        return RouteAdmittedEventAsync(
            admissionLease,
            subscription,
            envelope,
            callbackCancellation,
            runCancellation,
            draining);
    }

    private async ValueTask RouteStreamAsync(
        InboundRpcSubscriptionPlan subscription,
        ServerRoutePlan route,
        TransportEnvelope envelope,
        CancellationToken dispatchCancellation,
        CancellationToken callbackCancellation,
        CancellationToken runCancellation)
    {
        var replyTo = envelope.Headers[HeaderNames.ReplyTo];
        var requestId = envelope.Headers[HeaderNames.RequestId];
        if (string.IsNullOrWhiteSpace(replyTo) ||
            string.IsNullOrWhiteSpace(requestId) ||
            !int.TryParse(
                envelope.Headers[HeaderNames.StreamCredit],
                NumberStyles.None,
                CultureInfo.InvariantCulture,
                out var credit))
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.RoutingFailed,
                LogSeverity.Error,
                "Ignored streaming request '{0}.{1}' without a reply channel, request id, or credit.",
                null,
                route.Method.ContractName,
                route.Method.MethodName);
            return;
        }

        using var session = _streams.Open(requestId, credit, dispatchCancellation);
        try
        {
            // Lets the consumer cancel a handler that takes long to produce its first item.
            await SendStreamReplyAsync(
                    subscription,
                    replyTo,
                    _dispatcher.CreateStreamOpened(envelope),
                    session.Stopped)
                .ConfigureAwait(false);
            await foreach (var response in _dispatcher.DispatchStreamAsync(
                               route.Registration,
                               route.Method,
                               envelope,
                               subscription.Transport,
                               session.Token,
                               route.Protocol)
                           .ConfigureAwait(false))
            {
                // Only items take credit; the message that ends a stream always fits.
                if (response.Headers.Get(HeaderNames.MessageType, MessageType.StreamItem) ==
                    MessageType.StreamItem &&
                    !await session.WaitForCreditAsync(route.Registration.StreamIdleTimeout)
                        .ConfigureAwait(false))
                {
                    await AbandonStreamAsync(subscription, route, replyTo, envelope, session.Stopped)
                        .ConfigureAwait(false);
                    return;
                }

                await SendStreamReplyAsync(subscription, replyTo, response, session.Stopped)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
            when (callbackCancellation.IsCancellationRequested ||
                  runCancellation.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException) when (session.CanceledByConsumer)
        {
            // Nobody wants the rest, so the request is done.
        }
        catch (Exception exception)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.StreamDeliveryFailed,
                LogSeverity.Error,
                "Failed to deliver stream '{0}.{1}'; exception type '{2}'.",
                exception,
                route.Method.ContractName,
                route.Method.MethodName,
                exception.GetType().FullName);
        }
    }

    private async ValueTask AbandonStreamAsync(
        InboundRpcSubscriptionPlan subscription,
        ServerRoutePlan route,
        string replyTo,
        TransportEnvelope envelope,
        CancellationToken cancellationToken)
    {
        var timeout = route.Registration.StreamIdleTimeout;
        _logger.LogEvent(
            AnyProtocolLogEvents.StreamAbandoned,
            LogSeverity.Warning,
            "Closed stream '{0}.{1}' because its consumer took no further item within {2}.",
            null,
            route.Method.ContractName,
            route.Method.MethodName,
            timeout);
        AnyProtocolDiagnostics.RecordStreamAbandoned(
            route.Method.ContractName,
            route.Method.MethodName,
            route.Protocol.Value);
        var fault = await _dispatcher.CreateStreamFaultAsync(
                envelope,
                route.Method,
                new AnyProtocolFaultException(
                    new FaultMessage(
                        "stream_idle_timeout",
                        $"The stream was closed because no further item was taken within {timeout}.")),
                cancellationToken)
            .ConfigureAwait(false);
        await SendStreamReplyAsync(subscription, replyTo, fault, cancellationToken).ConfigureAwait(false);
    }

    private ValueTask SendStreamReplyAsync(
        InboundRpcSubscriptionPlan subscription,
        string replyTo,
        TransportEnvelope response,
        CancellationToken cancellationToken)
    {
        response.Headers[HeaderNames.StreamControl] = StreamControlChannel;
        return subscription.SendTransport.SendAsync(replyTo, response, cancellationToken);
    }

    private async ValueTask RouteAdmittedEventAsync(
        IAdmissionLease admissionLease,
        InboundEventSubscriptionPlan subscription,
        TransportEnvelope envelope,
        CancellationToken callbackCancellation,
        CancellationToken runCancellation,
        CancellationToken draining)
    {
        using (admissionLease)
        using (var linkedCancellation = CancellationTokenSource.CreateLinkedTokenSource(
                   callbackCancellation,
                   runCancellation))
        {
            var registration = subscription.Plan.Registration;
            var messageType = envelope.Headers.Get(HeaderNames.MessageType, MessageType.Event);
            var contractName = envelope.Headers[HeaderNames.Contract];
            var expectedContract = registration.EventType.FullName ?? registration.EventType.Name;
            if (messageType != MessageType.Event ||
                !string.Equals(contractName, expectedContract, StringComparison.Ordinal))
            {
                _logger.LogEvent(
                    AnyProtocolLogEvents.RoutingFailed,
                    LogSeverity.Warning,
                    "Ignored unmatched AnyProtocol event on channel '{0}'.",
                    null,
                    registration.Channel);
                return;
            }

            await _dispatcher.DeliverEventAsync(
                    registration,
                    envelope,
                    subscription.Transport,
                    draining,
                    linkedCancellation.Token)
                .ConfigureAwait(false);
        }
    }
}
