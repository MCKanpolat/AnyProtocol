using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.DependencyInjection.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Serializer.Abstraction;
using AnyProtocol.Serializer.Abstraction.Exceptions;

namespace AnyProtocol;

/// <summary>
/// Dispatches events to their registered consumers.
/// </summary>
internal sealed class EventMessageDispatcher
{
    private readonly IDependencyResolverFactory _resolverFactory;
    private readonly IMessageSerializer _serializer;
    private readonly HandlerInvoker _handlerInvoker;
    private readonly MessageFilterDelegate _pipeline;

    public EventMessageDispatcher(
        IDependencyResolverFactory resolverFactory,
        IMessageSerializer serializer,
        IEnumerable<IMessageFilter> filters,
        HandlerInvoker handlerInvoker)
    {
        _resolverFactory = resolverFactory ?? throw new ArgumentNullException(nameof(resolverFactory));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _handlerInvoker = handlerInvoker ?? throw new ArgumentNullException(nameof(handlerInvoker));
        _pipeline = PipelineBuilder.Build(
            ObservabilityFilters.AddDefaults(filters),
            _handlerInvoker.InvokeAsync);
    }

    /// <summary>Runs the pipeline and the handler once; failures reach the caller.</summary>
    public async ValueTask HandleAsync(
        EventRegistration registration,
        TransportEnvelope envelope,
        IMessagingProtocol transport,
        int attempt,
        CancellationToken draining,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(transport);

        await using var scope = _resolverFactory.CreateAsyncScope();
        var message = await _serializer.DeserializeAsync(
                registration.EventType,
                envelope.Body,
                cancellationToken)
            .ConfigureAwait(false) ??
            throw new SerializationFailedException(
                $"Event body for '{registration.EventType.FullName}' was null.");
        var context = new MessageContext(
            envelope.Headers,
            envelope.Body,
            registration.Channel,
            MessageType.Event,
            MessageDirection.Inbound,
            cancellationToken)
        {
            Message = message,
            Invocation = new MessageInvocation(
                cancellationToken,
                scope.Resolver,
                new DispatchState(null, registration, transport, attempt),
                draining: draining)
        };
        context.Items[DiagnosticContext.TransportNameKey] = registration.TransportName;
        await _pipeline(context).ConfigureAwait(false);
    }
}
