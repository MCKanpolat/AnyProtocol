namespace AnyProtocol.Abstraction;

/// <summary>
/// Defines operations for event consumer.
/// </summary>
/// <typeparam name="TEvent">The event type.</typeparam>
public interface IEventConsumer<in TEvent> where TEvent : class
{
    /// <summary>
    /// Handles one delivery of an event. Returning acknowledges it; throwing fails the attempt.
    /// </summary>
    /// <param name="event">The event.</param>
    /// <param name="context">The metadata of this delivery.</param>
    /// <param name="cancellationToken">Signaled when the handler has to stop.</param>
    /// <returns>A task that represents the handling of the event.</returns>
    ValueTask ConsumeAsync(TEvent @event, EventContext context, CancellationToken cancellationToken);
}