namespace AnyProtocol.Storage.Abstraction;

/// <summary>Coordinates durable inbox claims for at-least-once message delivery.</summary>
public interface IMessageDeduplicationStore
{
    /// <summary>Gets the logical provider registration name.</summary>
    string Name { get; }

    /// <summary>
    /// Atomically acquires a processing lease, or reports why it cannot: another owner holds a
    /// live lease, or the message was already completed within its retention window.
    /// </summary>
    ValueTask<DeduplicationResult> TryAcquireAsync(
        string key,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Extends a lease that is still owned. Returns <see langword="false"/> when the lease expired
    /// or belongs to someone else by now.
    /// </summary>
    ValueTask<bool> RenewAsync(
        MessageDeduplicationLease lease,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default);

    /// <summary>Marks a successfully processed lease as complete for the retention window.</summary>
    ValueTask CompleteAsync(
        MessageDeduplicationLease lease,
        TimeSpan retention,
        CancellationToken cancellationToken = default);

    /// <summary>Releases a failed processing lease so that the broker can redeliver it.</summary>
    ValueTask ReleaseAsync(
        MessageDeduplicationLease lease,
        CancellationToken cancellationToken = default);
}

/// <summary>The state of an inbox record at the time of an acquisition attempt.</summary>
public enum DeduplicationStatus
{
    /// <summary>The caller now owns the message and must process it.</summary>
    Acquired,

    /// <summary>Another owner is processing the message and may still fail.</summary>
    InProgress,

    /// <summary>The message was processed successfully.</summary>
    Completed
}

/// <summary>The outcome of an acquisition attempt.</summary>
/// <param name="Status">The state of the inbox record.</param>
/// <param name="Lease">The new lease when the status is <see cref="DeduplicationStatus.Acquired"/>.</param>
/// <param name="RetryAfter">
/// How long the current lease still lasts when the status is <see cref="DeduplicationStatus.InProgress"/>.
/// </param>
public readonly record struct DeduplicationResult(
    DeduplicationStatus Status,
    MessageDeduplicationLease? Lease = null,
    TimeSpan? RetryAfter = null);

/// <summary>Identifies ownership of one in-flight inbox record.</summary>
/// <param name="Key">The inbox key: the consumer identity and the message identifier.</param>
/// <param name="Token">The opaque ownership token issued by the store.</param>
public readonly record struct MessageDeduplicationLease(string Key, string Token);
