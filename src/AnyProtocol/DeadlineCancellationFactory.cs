using AnyProtocol.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol;

/// <summary>
/// Applies the deadline of an inbound request.
/// </summary>
internal sealed class DeadlineCancellationFactory
{
    private readonly IMessageEnvelopeFactory _envelopeFactory;
    private readonly TimeSpan _tolerance;
    private readonly ILogWriter _logger;

    public DeadlineCancellationFactory(
        IMessageEnvelopeFactory envelopeFactory,
        TimeSpan tolerance,
        ILogWriterFactory logWriterFactory)
    {
        _envelopeFactory = envelopeFactory ?? throw new ArgumentNullException(nameof(envelopeFactory));
        _tolerance = tolerance;
        _logger = (logWriterFactory ?? throw new ArgumentNullException(nameof(logWriterFactory)))
            .CreateLogWriter(nameof(DeadlineCancellationFactory));
    }

    /// <summary>
    /// Returns the fault of a request whose caller no longer waits, or null when it must run.
    /// </summary>
    public AnyProtocolFaultException? RejectExpired(
        TransportEnvelope request,
        ContractMethodDescriptor method,
        string transportName)
    {
        if (GetRemaining(request) is not { } remaining || remaining > TimeSpan.Zero)
        {
            return null;
        }

        Report(method, transportName, "Request '{0}.{1}' was past its deadline and was not executed.");
        return new AnyProtocolFaultException(CreateFault());
    }

    /// <summary>Records that the deadline passed while the handler ran.</summary>
    public AbandonedRequestException Abandon(ContractMethodDescriptor method, string transportName)
    {
        Report(method, transportName, "Request '{0}.{1}' passed its deadline while it was handled.");
        return new AbandonedRequestException(CreateFault());
    }

    private void Report(ContractMethodDescriptor method, string transportName, string message)
    {
        AnyProtocolDiagnostics.RecordExpired(method.ContractName, method.MethodName, transportName);
        _logger.LogEvent(
            AnyProtocolLogEvents.RequestExpired,
            LogSeverity.Warning,
            message,
            null,
            method.ContractName,
            method.MethodName);
    }

    private static FaultMessage CreateFault()
        => new("deadline_exceeded", "The request is past its deadline.");

    public CancellationTokenSource? Create(
        TransportEnvelope request,
        CancellationToken cancellationToken)
    {
        if (GetRemaining(request) is not { } remaining)
        {
            return null;
        }

        var source = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        source.CancelAfter(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero);
        return source;
    }

    private TimeSpan? GetRemaining(TransportEnvelope request)
        => DateTimeOffset.TryParse(request.Headers[HeaderNames.Deadline], out var deadline)
            ? deadline - _envelopeFactory.GetUtcNow() + _tolerance
            : null;
}

/// <summary>A handler that was canceled because the caller of its request stopped waiting.</summary>
internal sealed class AbandonedRequestException(FaultMessage fault) : AnyProtocolFaultException(fault);
