using System.Globalization;
using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol;

/// <summary>Describes a received message that nobody is waiting for a reply to.</summary>
/// <param name="Envelope">The envelope exactly as the transport delivered it.</param>
/// <param name="Transport">The transport the message arrived on.</param>
/// <param name="Channel">The logical channel, used to address the dead-letter destination.</param>
/// <param name="Contract">The contract or event type name.</param>
/// <param name="Method">The contract method, or null for an event.</param>
/// <param name="ProtocolName">The protocol name used in diagnostics.</param>
internal sealed record OneWayDelivery(
    TransportEnvelope Envelope,
    IMessagingProtocol Transport,
    string Channel,
    string Contract,
    ContractMethodDescriptor? Method,
    string ProtocolName);

/// <summary>
/// Owns the failure policy of one-way messages: how often a handler is attempted and where the
/// message goes when it cannot be processed. Returning means the transport may acknowledge;
/// throwing means it must not.
/// </summary>
internal sealed class OneWayDeliveryExecutor
{
    private readonly FaultMessageSender _faultMessageSender;
    private readonly ILogWriter _logger;

    public OneWayDeliveryExecutor(FaultMessageSender faultMessageSender, ILogWriterFactory logWriterFactory)
    {
        _faultMessageSender = faultMessageSender;
        _logger = logWriterFactory.CreateLogWriter(nameof(OneWayDeliveryExecutor));
    }

    /// <summary>Attempts the message according to <paramref name="policy"/>.</summary>
    /// <param name="delivery">The received message.</param>
    /// <param name="policy">The retry and dead-letter policy.</param>
    /// <param name="attempt">
    /// Runs the handler once over a private copy of the envelope; gets the attempt's number.
    /// </param>
    /// <param name="retryInProcess">
    /// False when the caller is waiting for the outcome, so that a failure is final at once.
    /// </param>
    /// <param name="stopRetrying">Signaled when the bus starts to drain.</param>
    /// <param name="cancellationToken">Cancels the running handler.</param>
    public async ValueTask ExecuteAsync(
        OneWayDelivery delivery,
        DeliveryPolicy policy,
        Func<TransportEnvelope, int, CancellationToken, ValueTask> attempt,
        bool retryInProcess,
        CancellationToken stopRetrying,
        CancellationToken cancellationToken)
    {
        var maxAttempts = retryInProcess ? policy.MaxAttempts : 1;
        for (var number = 1; ; number++)
        {
            Exception failure;
            try
            {
                // Filters may change headers, so no attempt sees what an earlier one left behind.
                await attempt(
                        new TransportEnvelope(new MessageHeaders(delivery.Envelope.Headers), delivery.Envelope.Body),
                        number,
                        cancellationToken)
                    .ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                failure = exception;
            }

            if (number < maxAttempts && IsTransient(policy, failure))
            {
                var delay = BackoffDelay.Compute(number, policy.InitialDelay, policy.MaxDelay, policy.JitterFactor);
                _logger.LogEvent(
                    AnyProtocolLogEvents.RetryScheduled,
                    LogSeverity.Warning,
                    "Attempt {0} of {1} for '{2}' failed; retrying in {3}.",
                    failure,
                    number,
                    maxAttempts,
                    delivery.Contract,
                    delay);
                AnyProtocolDiagnostics.RecordRetry(delivery.Contract, delivery.Method?.MethodName, delivery.ProtocolName);
                await WaitAsync(delay, stopRetrying, cancellationToken).ConfigureAwait(false);
                continue;
            }

            await CompleteFailedAsync(delivery, policy, failure, number, cancellationToken).ConfigureAwait(false);
            return;
        }
    }

    /// <summary>Settles a message that will not be attempted again.</summary>
    public async ValueTask CompleteFailedAsync(
        OneWayDelivery delivery,
        DeliveryPolicy policy,
        Exception failure,
        int attempts,
        CancellationToken cancellationToken)
    {
        await _faultMessageSender.NotifyErrorHandlersAsync(
                delivery.Envelope,
                delivery.Method,
                failure,
                cancellationToken)
            .ConfigureAwait(false);
        if (!string.IsNullOrWhiteSpace(delivery.Envelope.Headers[HeaderNames.ReplyTo]))
        {
            await _faultMessageSender.SendReplyAsync(
                    delivery.Envelope,
                    delivery.Transport,
                    failure,
                    cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        if (delivery.Transport is IDeadLetterTransport deadLetter && !policy.DiscardFailedMessages)
        {
            var headers = new MessageHeaders(delivery.Envelope.Headers)
            {
                [HeaderNames.DeadLetterAttempts] = attempts.ToString(CultureInfo.InvariantCulture)
            };
            await deadLetter.SendToDeadLetterAsync(
                    delivery.Channel,
                    new TransportEnvelope(headers, delivery.Envelope.Body),
                    failure,
                    cancellationToken)
                .ConfigureAwait(false);
            _logger.LogEvent(
                AnyProtocolLogEvents.DeadLettered,
                LogSeverity.Warning,
                "'{0}' from channel '{1}' was dead-lettered after {2} attempt(s).",
                failure,
                delivery.Contract,
                delivery.Channel,
                attempts);
            AnyProtocolDiagnostics.RecordDeadLetter(
                delivery.Envelope.Headers,
                delivery.Contract,
                delivery.Method?.MethodName,
                delivery.ProtocolName);
            return;
        }

        _logger.LogEvent(
            AnyProtocolLogEvents.UnhandledMessageError,
            LogSeverity.Error,
            "'{0}' from channel '{1}' was dropped after {2} attempt(s); exception type '{3}'.",
            failure,
            delivery.Contract,
            delivery.Channel,
            attempts,
            failure.GetType().FullName);
        AnyProtocolDiagnostics.RecordDiscarded(delivery.Contract, delivery.Method?.MethodName, delivery.ProtocolName);
    }

    private bool IsTransient(DeliveryPolicy policy, Exception failure)
    {
        try
        {
            return policy.ShouldRetry(failure);
        }
        catch (Exception exception)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.ErrorHandlerFailed,
                LogSeverity.Error,
                "The delivery failure classifier failed; the failure is treated as permanent.",
                exception);
            return false;
        }
    }

    private static async ValueTask WaitAsync(
        TimeSpan delay,
        CancellationToken stopRetrying,
        CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(stopRetrying, cancellationToken);
        try
        {
            await Task.Delay(delay, linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // The bus is draining: give the message back to the broker instead of holding it.
            throw new MessageAdmissionRejectedException();
        }
    }
}
