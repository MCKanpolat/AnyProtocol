namespace AnyProtocol.Logging.Abstraction;

/// <summary>
/// Provides the anyprotocol log events implementation used by AnyProtocol applications.
/// </summary>
public static class AnyProtocolLogEvents
{
    /// <summary>
    /// The operation started value.
    /// </summary>
    public const int OperationStarted = 1000;
    /// <summary>
    /// The operation completed value.
    /// </summary>
    public const int OperationCompleted = 1001;
    /// <summary>
    /// The retry scheduled value.
    /// </summary>
    public const int RetryScheduled = 1100;
    /// <summary>
    /// The operation timed out value.
    /// </summary>
    public const int OperationTimedOut = 1200;
    /// <summary>
    /// The operation cancelled value.
    /// </summary>
    public const int OperationCancelled = 1201;
    /// <summary>A request past its deadline was not executed.</summary>
    public const int RequestExpired = 1202;
    /// <summary>
    /// The operation faulted value.
    /// </summary>
    public const int OperationFaulted = 1300;
    /// <summary>
    /// The dead lettered value.
    /// </summary>
    public const int DeadLettered = 1400;
    /// <summary>
    /// The readiness failed value.
    /// </summary>
    public const int ReadinessFailed = 1500;
    /// <summary>
    /// The unhandled message error value.
    /// </summary>
    public const int UnhandledMessageError = 1600;
    /// <summary>
    /// The fault delivery failed value.
    /// </summary>
    public const int FaultDeliveryFailed = 1601;
    /// <summary>
    /// The error handler failed value.
    /// </summary>
    public const int ErrorHandlerFailed = 1602;
    /// <summary>
    /// The routing failure value.
    /// </summary>
    public const int RoutingFailed = 1603;
    /// <summary>
    /// The stream delivery failure value.
    /// </summary>
    public const int StreamDeliveryFailed = 1604;
    /// <summary>
    /// The forced shutdown cancellation value.
    /// </summary>
    public const int ForcedShutdownCancellation = 1605;
    /// <summary>A reply without a request identifier was dropped.</summary>
    public const int ReplyDiscarded = 1606;
    /// <summary>A stream was closed because its consumer took no further item in time.</summary>
    public const int StreamAbandoned = 1607;
    /// <summary>
    /// The ZeroMQ socket loop failed value.
    /// </summary>
    public const int ZeroMqSocketLoopFailed = 1700;
    /// <summary>
    /// The ZeroMQ decode failed value.
    /// </summary>
    public const int ZeroMqDecodeFailed = 1701;
    /// <summary>
    /// The ZeroMQ subscription handler failed value.
    /// </summary>
    public const int ZeroMqHandlerFailed = 1702;
    /// <summary>
    /// The ZeroMQ pending outbound failure value.
    /// </summary>
    public const int ZeroMqPendingOutboundFailed = 1703;
    /// <summary>A ZeroMQ reply was dropped because its client is gone or does not keep up.</summary>
    public const int ZeroMqReplyDropped = 1704;
    /// <summary>
    /// A transport subscription stopped consuming although nobody asked it to.
    /// </summary>
    public const int SubscriptionFaulted = 1800;
    /// <summary>
    /// A faulted transport subscription was recreated.
    /// </summary>
    public const int SubscriptionRestarted = 1801;
    /// <summary>
    /// The broker did not accept the acknowledgement of a processed message, which will be delivered again.
    /// </summary>
    public const int AcknowledgementRejected = 1802;
    /// <summary>
    /// A transport resource could not be released.
    /// </summary>
    public const int TransportCleanupFailed = 1803;
    /// <summary>
    /// A consumer reported an error it can recover from.
    /// </summary>
    public const int ConsumeFailed = 1804;
    /// <summary>A subscription without a consumer group started at the end of its topic.</summary>
    public const int UngroupedSubscription = 1805;
    /// <summary>
    /// The inbox lease of a running handler could not be renewed.
    /// </summary>
    public const int InboxLeaseLost = 1900;
    /// <summary>
    /// The inbox record of a processed or failed message could not be updated.
    /// </summary>
    public const int InboxUpdateFailed = 1901;
}
