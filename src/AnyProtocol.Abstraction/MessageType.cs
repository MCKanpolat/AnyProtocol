namespace AnyProtocol.Abstraction;

/// <summary>
/// Identifies the available message type values.
/// </summary>
public enum MessageType
{
    /// <summary>
    /// Indicates request.
    /// </summary>
    Request = 1,
    /// <summary>
    /// Indicates response.
    /// </summary>
    Response = 2,
    /// <summary>
    /// Indicates event.
    /// </summary>
    Event = 3,
    /// <summary>
    /// Indicates stream item.
    /// </summary>
    StreamItem = 4,
    /// <summary>
    /// Indicates stream complete.
    /// </summary>
    StreamComplete = 5,
    /// <summary>
    /// Indicates fault.
    /// </summary>
    Fault = 6,
    /// <summary>
    /// The server accepted a stream and can be told to stop it.
    /// </summary>
    StreamOpened = 7,
    /// <summary>
    /// The consumer of a stream can take further items.
    /// </summary>
    StreamCredit = 8,
    /// <summary>
    /// The consumer of a stream no longer wants it.
    /// </summary>
    StreamCancel = 9
}
