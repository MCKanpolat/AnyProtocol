using AnyProtocol.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Storage.Abstraction;

namespace AnyProtocol;

/// <summary>Configures inbox lease and completed-record lifetimes.</summary>
public sealed record InboxDeduplicationOptions
{
    /// <summary>Gets or initializes the logical deduplication store name.</summary>
    public required string StoreName { get; init; }

    /// <summary>
    /// Gets or initializes how long an abandoned worker may own an in-flight lease. A running
    /// handler renews its lease, so it may take longer than this.
    /// </summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or initializes how long a completed message remains deduplicated.</summary>
    public TimeSpan Retention { get; init; } = TimeSpan.FromHours(24);
}

/// <summary>
/// Prevents repeated execution of one-way messages with the same message ID by the same consumer.
/// A message is skipped only after it completed; while another owner is processing it, the delivery
/// waits and takes over if that owner disappears.
/// </summary>
public sealed class InboxDeduplicationFilter : IMessageFilter
{
    /// <summary>The context item set to <see langword="true"/> for a suppressed duplicate.</summary>
    public const string DuplicateItemKey = "anyprotocol.inbox.duplicate";

    private const int CompletionAttempts = 3;
    private static readonly TimeSpan MinimumPollDelay = TimeSpan.FromMilliseconds(10);
    private static readonly TimeSpan MaximumPollDelay = TimeSpan.FromSeconds(1);
    private readonly InboxDeduplicationOptions _options;

    /// <summary>Creates an inbox filter for one named store.</summary>
    public InboxDeduplicationFilter(InboxDeduplicationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.StoreName);
        if (options.LeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "LeaseDuration must be positive.");
        }

        if (options.Retention <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "Retention must be positive.");
        }

        _options = options;
    }

    /// <inheritdoc />
    public async ValueTask InvokeAsync(IMessageContext context, MessageFilterDelegate next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);
        if (!RequiresInbox(context))
        {
            await next(context).ConfigureAwait(false);
            return;
        }

        var messageId = context.Headers[HeaderNames.MessageId];
        if (string.IsNullOrWhiteSpace(messageId))
        {
            throw new InvalidOperationException(
                $"Inbound one-way message on channel '{context.Channel}' has no " +
                $"'{HeaderNames.MessageId}' header and cannot be deduplicated.");
        }

        var store = ResolveStore(context);
        var lease = await AcquireAsync(store, $"{ConsumerIdentity(context)}|{messageId}", context)
            .ConfigureAwait(false);
        if (lease is null)
        {
            context.Items[DuplicateItemKey] = true;
            return;
        }

        try
        {
            await RunRenewingAsync(store, lease.Value, context, next).ConfigureAwait(false);
        }
        catch
        {
            await ReleaseAsync(store, lease.Value, context).ConfigureAwait(false);
            throw;
        }

        await CompleteAsync(store, lease.Value, context).ConfigureAwait(false);
    }

    internal string StoreName => _options.StoreName;

    private static bool RequiresInbox(IMessageContext context)
        => context.Direction == MessageDirection.Inbound &&
           (context.MessageType == MessageType.Event ||
            context.Method?.Operation == ContractOperation.Send);

    // Two consumers of one message each have to process it, even when they share a store.
    private static string ConsumerIdentity(IMessageContext context)
    {
        if (MessageContextRuntime.Get(context).DispatchState?.EventRegistration is { } registration)
        {
            var consumer = registration.ConsumerGroup ?? registration.HandlerType.FullName;
            return $"{consumer}:{registration.EventType.FullName}";
        }

        return context.Method is { } method
            ? $"{method.ContractName}.{method.MethodName}"
            : context.Channel;
    }

    /// <summary>Returns a lease, or null when the message was already processed.</summary>
    private async ValueTask<MessageDeduplicationLease?> AcquireAsync(
        IMessageDeduplicationStore store,
        string key,
        IMessageContext context)
    {
        var draining = MessageContextRuntime.Get(context).Draining;
        while (true)
        {
            var result = await store.TryAcquireAsync(key, _options.LeaseDuration, context.CancellationToken)
                .ConfigureAwait(false);
            switch (result.Status)
            {
                case DeduplicationStatus.Acquired:
                    return result.Lease ?? throw new InvalidOperationException(
                        $"Deduplication store '{store.Name}' reported an acquisition without a lease.");
                case DeduplicationStatus.Completed:
                    return null;
            }

            // The owner usually finishes long before its lease would expire, so look again early.
            var delay = result.RetryAfter is { } retryAfter && retryAfter < MaximumPollDelay
                ? retryAfter
                : MaximumPollDelay;
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(
                draining,
                context.CancellationToken);
            try
            {
                await Task.Delay(delay < MinimumPollDelay ? MinimumPollDelay : delay, wait.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!context.CancellationToken.IsCancellationRequested)
            {
                // The bus is draining: give the message back to the broker instead of holding it.
                throw new MessageAdmissionRejectedException();
            }
        }
    }

    private async ValueTask RunRenewingAsync(
        IMessageDeduplicationStore store,
        MessageDeduplicationLease lease,
        IMessageContext context,
        MessageFilterDelegate next)
    {
        using var finished = new CancellationTokenSource();
        var renewal = RenewUntilAsync(store, lease, context, finished.Token);
        try
        {
            await next(context).ConfigureAwait(false);
        }
        finally
        {
            await finished.CancelAsync().ConfigureAwait(false);
            await renewal.ConfigureAwait(false);
        }
    }

    private async Task RenewUntilAsync(
        IMessageDeduplicationStore store,
        MessageDeduplicationLease lease,
        IMessageContext context,
        CancellationToken finished)
    {
        var interval = _options.LeaseDuration / 3;
        while (true)
        {
            await Task.Delay(interval, finished).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (finished.IsCancellationRequested)
            {
                return;
            }

            try
            {
                if (!await store.RenewAsync(lease, _options.LeaseDuration, finished).ConfigureAwait(false))
                {
                    Report(context, store, AnyProtocolLogEvents.InboxLeaseLost, "lease_lost", null);
                    return;
                }
            }
            catch (OperationCanceledException) when (finished.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                Report(context, store, AnyProtocolLogEvents.InboxLeaseLost, "renew_failed", exception);
            }
        }
    }

    // The handler already succeeded, so a store failure must not make the message run again.
    private async ValueTask CompleteAsync(
        IMessageDeduplicationStore store,
        MessageDeduplicationLease lease,
        IMessageContext context)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await store.CompleteAsync(lease, _options.Retention, CancellationToken.None)
                    .ConfigureAwait(false);
                return;
            }
            catch (Exception exception)
            {
                if (attempt == CompletionAttempts)
                {
                    Report(context, store, AnyProtocolLogEvents.InboxUpdateFailed, "complete_failed", exception);
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(100 * attempt), CancellationToken.None)
                    .ConfigureAwait(false);
            }
        }
    }

    private static async ValueTask ReleaseAsync(
        IMessageDeduplicationStore store,
        MessageDeduplicationLease lease,
        IMessageContext context)
    {
        try
        {
            await store.ReleaseAsync(lease, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // The handler's own failure is the one to report to the caller.
            Report(context, store, AnyProtocolLogEvents.InboxUpdateFailed, "release_failed", exception);
        }
    }

    private static void Report(
        IMessageContext context,
        IMessageDeduplicationStore store,
        int eventId,
        string failure,
        Exception? exception)
    {
        AnyProtocolDiagnostics.RecordInboxFailure(store.Name, failure);
        var factory = MessageContextRuntime.Get(context).Services?
            .ResolveAll<ILogWriterFactory>()
            .LastOrDefault() ?? NullLogWriterFactory.Instance;
        factory.CreateLogWriter(nameof(InboxDeduplicationFilter)).LogEvent(
            eventId,
            LogSeverity.Warning,
            "Inbox store '{0}' reported '{1}' for a message on channel '{2}'.",
            exception,
            store.Name,
            failure,
            context.Channel);
    }

    private IMessageDeduplicationStore ResolveStore(IMessageContext context)
    {
        var stores = MessageContextRuntime.Get(context).Services?
            .ResolveAll<IMessageDeduplicationStore>() ?? [];
        return stores.SingleOrDefault(
                   store => string.Equals(store.Name, _options.StoreName, StringComparison.OrdinalIgnoreCase)) ??
               throw new InvalidOperationException(
                   $"No message deduplication store named '{_options.StoreName}' is registered.");
    }
}
