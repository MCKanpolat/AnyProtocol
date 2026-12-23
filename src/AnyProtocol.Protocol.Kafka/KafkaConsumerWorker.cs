using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using Confluent.Kafka;

namespace AnyProtocol.Protocol.Kafka;

/// <summary>
/// Runs one consumer of a subscription and replaces it when it fails. Messages are processed one at
/// a time; while a handler takes long, the consumer pauses its partitions and keeps polling, so
/// that the group does not expel it.
/// </summary>
internal sealed class KafkaConsumerWorker(KafkaSubscription subscription)
{
    // Handlers that finish within this window cost no pause and resume.
    private static readonly TimeSpan FastPathWindow = TimeSpan.FromMilliseconds(500);

    // A rebalance holds up the whole group, so it waits only this long for the running handler.
    private static readonly TimeSpan RebalanceGracePeriod = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan FirstRestartDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaximumRestartDelay = TimeSpan.FromSeconds(30);

    private InFlight? _inFlight;
    private TimeSpan _restartDelay = FirstRestartDelay;
    private int _consecutiveHandlerFailures;
    private int _consecutiveConsumeFailures;
    private bool _paused;
    private volatile bool _faulted;

    public bool IsFaulted => _faulted;

    private ILogWriter Logger => subscription.Owner.Logger;

    public async Task RunAsync()
    {
        while (!subscription.Stopping.IsCancellationRequested)
        {
            try
            {
                await ConsumeAsync().ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (subscription.Stopping.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                ReportFault(exception);
                if (!subscription.IsStarted)
                {
                    // A subscription that never worked fails its caller instead of retrying.
                    subscription.FailStartup(exception);
                    return;
                }
            }

            await Task.Delay(_restartDelay, subscription.Quiescing)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (subscription.Quiescing.IsCancellationRequested)
            {
                return;
            }

            _restartDelay = TimeSpan.FromTicks(
                Math.Min(_restartDelay.Ticks * 2, MaximumRestartDelay.Ticks));
            Logger.LogEvent(
                AnyProtocolLogEvents.SubscriptionRestarted,
                LogSeverity.Warning,
                "Recreating the Kafka consumer for topic '{0}' in group '{1}'.",
                null,
                subscription.Topic,
                subscription.Group);
        }
    }

    private void ReportFault(Exception exception)
    {
        _faulted = true;
        AnyProtocolDiagnostics.RecordTransportFailure("kafka", "subscription_faulted");
        Logger.LogEvent(
            AnyProtocolLogEvents.SubscriptionFaulted,
            LogSeverity.Error,
            "Kafka consumer for topic '{0}' in group '{1}' stopped.",
            exception,
            subscription.Topic,
            subscription.Group);
    }

    private async Task ConsumeAsync()
    {
        using var consumer = BuildConsumer();
        _inFlight = null;
        _paused = false;
        consumer.Subscribe(subscription.Topic);
        try
        {
            while (!subscription.Stopping.IsCancellationRequested)
            {
                if (!TryConsume(consumer, subscription.Owner.Options.ConsumerPollInterval, out var result))
                {
                    await DelayAsync(consumer, BackoffOf(_consecutiveConsumeFailures)).ConfigureAwait(false);
                    continue;
                }

                if (result is null || result.IsPartitionEOF)
                {
                    continue;
                }

                if (!await ProcessAsync(consumer, result).ConfigureAwait(false))
                {
                    return;
                }
            }
        }
        finally
        {
            // A consumer that failed must not be replaced while its handler still runs.
            if (_inFlight is { } unfinished)
            {
                _inFlight = null;
                await unfinished.Handling.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }

            consumer.Close();
        }
    }

    private IConsumer<string, byte[]> BuildConsumer()
    {
        var builder = new ConsumerBuilder<string, byte[]>(
            subscription.Owner.CreateConsumerConfig(subscription.Group, subscription.StartAtEnd));
        if (subscription.StartAtEnd)
        {
            builder.SetPartitionsAssignedHandler(
                (consumer, partitions) =>
                {
                    var offsets = subscription.StartOffsets(consumer, partitions);
                    OnAssigned();
                    return offsets;
                });
        }
        else
        {
            builder.SetPartitionsAssignedHandler((_, _) => OnAssigned());
        }

        builder.SetOffsetsCommittedHandler(OnCommitted);
        builder.SetPartitionsRevokedHandler(OnRevoked);
        builder.SetPartitionsLostHandler(OnLost);
        return builder.Build();
    }

    private void OnAssigned()
    {
        _faulted = false;
        _restartDelay = FirstRestartDelay;
        subscription.OnAssigned();
    }

    // Runs inside Consume while the partitions are still owned.
    private void OnRevoked(IConsumer<string, byte[]> consumer, List<TopicPartitionOffset> revoked)
    {
        var inFlight = _inFlight;
        if (inFlight is null || revoked.All(offset => offset.TopicPartition != inFlight.Result.TopicPartition))
        {
            return;
        }

        inFlight.Revoked = true;
        if (Task.WaitAny([inFlight.Handling], RebalanceGracePeriod) == 0 &&
            inFlight.Handling.IsCompletedSuccessfully)
        {
            Commit(consumer, inFlight.Result);
            inFlight.Committed = true;
        }
    }

    private void OnLost(IConsumer<string, byte[]> consumer, List<TopicPartitionOffset> lost)
    {
        var inFlight = _inFlight;
        if (inFlight is not null && lost.Any(offset => offset.TopicPartition == inFlight.Result.TopicPartition))
        {
            inFlight.Lost = true;
        }
    }

    /// <summary>Returns false when the consumer must not take another message.</summary>
    private async ValueTask<bool> ProcessAsync(
        IConsumer<string, byte[]> consumer,
        ConsumeResult<string, byte[]> result)
    {
        var handling = subscription.TryDispatch(KafkaEnvelopeMapper.CreateEnvelope(result));
        if (handling is null)
        {
            return false;
        }

        var inFlight = new InFlight(result, handling);
        _inFlight = inFlight;
        await handling.WaitAsync(FastPathWindow).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!handling.IsCompleted)
        {
            await KeepPollingAsync(consumer, handling).ConfigureAwait(false);
        }

        try
        {
            await handling.ConfigureAwait(false);
        }
        catch (MessageAdmissionRejectedException)
        {
            return false;
        }
        catch (OperationCanceledException) when (subscription.Stopping.IsCancellationRequested)
        {
            return false;
        }
        catch (DeadLetterUnavailableException exception)
        {
            // Restarting would read the same message and fail the same way.
            ReportFault(exception);
            return false;
        }
        catch (Exception exception)
        {
            // Not acknowledged: the offset stays uncommitted and the message is read again.
            Logger.LogEvent(
                AnyProtocolLogEvents.UnhandledMessageError,
                LogSeverity.Error,
                "Kafka message from topic '{0}' was not processed; it is read again.",
                exception,
                result.Topic);
            _inFlight = null;
            Rewind(consumer, result.TopicPartitionOffset);
            await DelayAsync(consumer, BackoffOf(++_consecutiveHandlerFailures)).ConfigureAwait(false);
            return !subscription.Quiescing.IsCancellationRequested;
        }

        _consecutiveHandlerFailures = 0;
        _inFlight = null;
        Acknowledge(consumer, inFlight);
        Resume(consumer);
        return true;
    }

    private void Acknowledge(IConsumer<string, byte[]> consumer, InFlight inFlight)
    {
        if (inFlight.Committed || inFlight.Lost)
        {
            return;
        }

        var result = inFlight.Result;
        if (inFlight.Revoked && !consumer.Assignment.Contains(result.TopicPartition))
        {
            ReportRejectedAcknowledgement(null, result.Topic);
            return;
        }

        Commit(consumer, result);
        if (inFlight.Revoked)
        {
            // The partition came back and would otherwise be read from before this message.
            Rewind(consumer, new TopicPartitionOffset(result.TopicPartition, result.Offset + 1));
        }
    }

    // Marks a handled message for the next background commit, which a revocation or close runs first.
    private void Commit(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result)
    {
        try
        {
            consumer.StoreOffset(result);
        }
        catch (KafkaException exception) when (!exception.Error.IsFatal)
        {
            ReportRejectedAcknowledgement(exception, result.Topic);
        }
    }

    private void OnCommitted(IConsumer<string, byte[]> consumer, CommittedOffsets committed)
    {
        if (committed.Error.IsError && committed.Error.Code != ErrorCode.Local_NoOffset)
        {
            ReportRejectedAcknowledgement(new KafkaException(committed.Error), subscription.Topic);
        }
    }

    private void ReportRejectedAcknowledgement(Exception? exception, string topic)
    {
        AnyProtocolDiagnostics.RecordTransportFailure("kafka", "acknowledgement_rejected");
        Logger.LogEvent(
            AnyProtocolLogEvents.AcknowledgementRejected,
            LogSeverity.Warning,
            "Kafka did not take the commit of a processed message from topic '{0}'; " +
            "it will be delivered again.",
            exception,
            topic);
    }

    private void Rewind(IConsumer<string, byte[]> consumer, TopicPartitionOffset offset)
    {
        try
        {
            consumer.Seek(offset);
        }
        catch (KafkaException exception) when (!exception.Error.IsFatal)
        {
            // The partition moved to another consumer, which starts at the committed offset.
            Logger.LogEvent(
                AnyProtocolLogEvents.AcknowledgementRejected,
                LogSeverity.Warning,
                "Kafka could not rewind topic '{0}'; its partition is no longer assigned here.",
                exception,
                offset.Topic);
        }
    }

    private async ValueTask DelayAsync(IConsumer<string, byte[]> consumer, TimeSpan delay)
    {
        await KeepPollingAsync(consumer, Task.Delay(delay, subscription.Quiescing)).ConfigureAwait(false);
        Resume(consumer);
    }

    // Polling with everything paused keeps the membership alive without taking messages.
    private async ValueTask KeepPollingAsync(IConsumer<string, byte[]> consumer, Task work)
    {
        while (!work.IsCompleted)
        {
            consumer.Pause(consumer.Assignment);
            _paused = true;
            if (TryConsume(consumer, TimeSpan.Zero, out var stray) &&
                stray is { IsPartitionEOF: false })
            {
                // A partition assigned during this poll was not paused yet.
                Rewind(consumer, stray.TopicPartitionOffset);
            }

            await Task.WhenAny(work, Task.Delay(subscription.Owner.Options.ConsumerPollInterval))
                .ConfigureAwait(false);
        }
    }

    private void Resume(IConsumer<string, byte[]> consumer)
    {
        if (_paused)
        {
            consumer.Resume(consumer.Assignment);
            _paused = false;
        }
    }

    private bool TryConsume(
        IConsumer<string, byte[]> consumer,
        TimeSpan timeout,
        out ConsumeResult<string, byte[]>? result)
    {
        try
        {
            result = consumer.Consume(timeout);
            _consecutiveConsumeFailures = 0;
            return true;
        }
        catch (ConsumeException exception) when (!exception.Error.IsFatal)
        {
            _consecutiveConsumeFailures++;
            AnyProtocolDiagnostics.RecordTransportFailure("kafka", "consume_error");
            Logger.LogEvent(
                AnyProtocolLogEvents.ConsumeFailed,
                LogSeverity.Warning,
                "Kafka consumer for topic '{0}' reported an error and continues.",
                exception,
                subscription.Topic);
            result = null;
            return false;
        }
    }

    private static TimeSpan BackoffOf(int failures)
        => TimeSpan.FromMilliseconds(Math.Min(100 * Math.Pow(2, Math.Min(failures - 1, 16)), 5_000));

    private sealed class InFlight(ConsumeResult<string, byte[]> result, Task handling)
    {
        public ConsumeResult<string, byte[]> Result { get; } = result;

        public Task Handling { get; } = handling;

        public bool Revoked { get; set; }

        public bool Committed { get; set; }

        public bool Lost { get; set; }
    }
}
