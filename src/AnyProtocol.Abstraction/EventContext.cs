namespace AnyProtocol.Abstraction;

/// <summary>What is known about one delivery of an event.</summary>
/// <param name="MessageId">The id of the event, which stays the same on every delivery.</param>
/// <param name="CorrelationId">The publisher's correlation id, when it set one.</param>
/// <param name="Channel">The channel the event arrived on.</param>
/// <param name="Attempt">
/// The number of this attempt, starting at 1. It counts the retries of one delivery and starts
/// over when the broker delivers the message again.
/// </param>
/// <param name="Headers">The message metadata.</param>
public sealed record EventContext(
    string? MessageId,
    string? CorrelationId,
    string Channel,
    int Attempt,
    IReadOnlyDictionary<string, string> Headers);
