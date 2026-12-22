namespace AnyProtocol.Protocol.Abstraction;

/// <summary>
/// Thrown when a message can neither be processed nor dead-lettered. A transport that receives it
/// from a delivery must not acknowledge the message, and must stop the subscription and report it.
/// </summary>
public sealed class DeadLetterUnavailableException : InvalidOperationException
{
    /// <summary>Initializes the exception.</summary>
    /// <param name="message">The description.</param>
    /// <param name="innerException">The failure that could not be dead-lettered.</param>
    public DeadLetterUnavailableException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
