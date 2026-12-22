using AnyProtocol.Abstraction;
using AnyProtocol.Serializer.Abstraction.Exceptions;
using AnyProtocol.Storage.Abstraction;

namespace AnyProtocol.Configuration;

/// <summary>
/// Decides what happens when the handler of a one-way message (an event, or a send that expects no
/// reply) fails. The bus applies it to the messages it receives from its own subscriptions; hosts
/// whose caller is waiting for the outcome, such as REST and gRPC, attempt a message once.
/// </summary>
public sealed record DeliveryPolicy
{
    /// <summary>Gets the number of attempts, including the first one.</summary>
    public int MaxAttempts { get; init; } = 5;

    /// <summary>Gets the delay before the second attempt; each later delay doubles.</summary>
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Gets the upper bound of the delay between attempts.</summary>
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets the fraction by which each delay is randomly varied.</summary>
    public double JitterFactor { get; init; } = 0.2;

    /// <summary>Gets the classifier that tells a failure worth another attempt from a permanent one.</summary>
    public Func<Exception, bool> ShouldRetry { get; init; } = DeliveryFailureClassifier.IsTransient;

    /// <summary>
    /// Gets whether a message that cannot be processed is dropped instead of being written to the
    /// dead-letter channel. Off by default.
    /// </summary>
    public bool DiscardFailedMessages { get; init; }

    internal void Validate()
    {
        if (MaxAttempts <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxAttempts), "MaxAttempts must be positive.");
        }

        if (InitialDelay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(InitialDelay), "InitialDelay must not be negative.");
        }

        if (MaxDelay < InitialDelay)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxDelay),
                "MaxDelay must be greater than or equal to InitialDelay.");
        }

        if (JitterFactor is < 0 or > 1)
        {
            throw new ArgumentOutOfRangeException(nameof(JitterFactor), "JitterFactor must be between zero and one.");
        }

        ArgumentNullException.ThrowIfNull(ShouldRetry);
    }
}

/// <summary>The default classification of delivery failures.</summary>
public static class DeliveryFailureClassifier
{
    /// <summary>Returns whether another attempt could succeed.</summary>
    public static bool IsTransient(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return exception switch
        {
            SerializationFailedException => false,
            AnyProtocolValidationException => false,
            AnyProtocolFaultException fault => fault.Fault.Retryable,
            LargePayloadException payload => payload.Retryable,
            _ => true
        };
    }
}
