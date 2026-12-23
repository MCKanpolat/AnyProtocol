using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using AnyProtocol.Abstraction;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace AnyProtocol.Protocol.Kafka;

/// <summary>
/// Implements kafka messaging messaging transport operations.
/// </summary>
public sealed class KafkaMessagingProtocol :
    ISendTransport,
    ISubscriptionTransport,
    IDeadLetterTransport,
    ITransportReadiness,
    ITransportRuntimeAware
{
    private volatile ILogWriter _logger =
        NullLogWriterFactory.Instance.CreateLogWriter(nameof(KafkaMessagingProtocol));

    // How long a reply topic that only the broker may create is waited for.
    private static readonly TimeSpan ReplyTopicAppearance = TimeSpan.FromSeconds(5);
    private const int CommitIntervalMilliseconds = 100;
    private readonly KafkaProtocolOptions _options;

    internal KafkaProtocolOptions Options => _options;

    internal ILogWriter Logger => _logger;
    private readonly IProducer<string, byte[]> _producer;
    private readonly IAdminClient _admin;
    private readonly ConcurrentDictionary<string, Lazy<Task>> _topics = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Guid, KafkaSubscription> _subscriptions = new();
    private int _disposed;

    /// <summary>
    /// Initializes a new instance of the KafkaMessagingProtocol class.
    /// </summary>
    /// <param name="options">The options that control the operation.</param>
    public KafkaMessagingProtocol(KafkaProtocolOptions options)
    {
        _options = KafkaProtocolOptionsValidator.Validate(options);

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = options.ClientId,
            EnableIdempotence = true,
            Acks = Acks.All
        };
        KafkaProtocolOptionsValidator.ApplyOverrides(producerConfig, options.ProducerConfig);
        _producer = new ProducerBuilder<string, byte[]>(producerConfig).Build();

        _admin = new AdminClientBuilder(
                new AdminClientConfig
                {
                    BootstrapServers = options.BootstrapServers,
                    ClientId = $"{options.ClientId}-admin"
                })
            .Build();
    }

    /// <inheritdoc />
    public void Attach(TransportRuntimeContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        _logger = context.LogWriterFactory.CreateLogWriter(nameof(KafkaMessagingProtocol));
    }

    /// <summary>
    /// Gets the optional transport capabilities supported by this protocol.
    /// </summary>
    /// <value>The capabilities.</value>
    public TransportCapabilities Capabilities =>
        TransportCapabilities.CompetingConsumers |
        TransportCapabilities.NativeHeaders;

    /// <summary>
    /// Gets the delivery and ordering guarantees provided by this protocol.
    /// </summary>
    /// <value>The semantics.</value>
    public TransportSemantics Semantics { get; } = new()
    {
        DeliveryGuarantee = TransportDeliveryGuarantee.AtLeastOnce,
        Ordering = TransportOrdering.PerPartition,
        Durability = TransportDurability.Durable,
        SupportsCompetingConsumers = true,
        SupportsPartitioning = true,
        SupportsBackpressure = true,
        SupportsCancellation = true
    };

    /// <summary>
    /// Sends a transport envelope to the specified logical channel.
    /// </summary>
    /// <param name="channel">The logical message channel.</param>
    /// <param name="envelope">The transport envelope to process.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async ValueTask SendAsync(
        string channel,
        TransportEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(envelope);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        // The producer publishes even for a canceled token and only cancels the wait.
        cancellationToken.ThrowIfCancellationRequested();

        var topic = GetTopic(channel);
        // A private topic belongs to the instance that listens on it. Creating it here would bring
        // back the topic of an instance that is already gone.
        if (!ReservedChannels.IsPrivateToInstance(channel))
        {
            await EnsureTopicAsync(topic, replyTopic: false, cancellationToken).ConfigureAwait(false);
        }

        await ProduceAsync(topic, envelope, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Subscribes a handler to envelopes received from the specified logical channel.
    /// </summary>
    /// <param name="channel">The logical message channel.</param>
    /// <param name="handler">The callback invoked for each received message.</param>
    /// <param name="options">The options that control the operation.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task whose result contains the subscribe async.</returns>
    public async ValueTask<ITransportSubscription> SubscribeAsync(
        string channel,
        Func<TransportEnvelope, CancellationToken, ValueTask> handler,
        SubscriptionOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(handler);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        options ??= new SubscriptionOptions();
        if (options.MaxConcurrency <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                options.MaxConcurrency,
                "MaxConcurrency must be greater than zero.");
        }

        var topic = GetTopic(channel);
        var replyTopic = ReservedChannels.IsPrivateToInstance(channel);
        await EnsureTopicAsync(topic, replyTopic, cancellationToken).ConfigureAwait(false);
        if (replyTopic && !_options.AutoCreateTopics)
        {
            await RequireReplyTopicAsync(topic, cancellationToken).ConfigureAwait(false);
        }

        // Without a group every instance receives what is published while it listens.
        var ungrouped = string.IsNullOrWhiteSpace(options.ConsumerGroup);
        if (ungrouped && !replyTopic)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.UngroupedSubscription,
                LogSeverity.Info,
                "Kafka subscription for topic '{0}' has no consumer group. This instance receives " +
                "every message published from now on, and nothing published before.",
                null,
                topic);
        }

        var group = ungrouped
            ? $"{_options.ClientId}.{SanitizeGroup(channel)}.{Guid.NewGuid():N}"
            : options.ConsumerGroup!;
        var id = Guid.NewGuid();
        var subscription = new KafkaSubscription(
            this,
            topic,
            group,
            handler,
            await GetWorkerCountAsync(topic, options.MaxConcurrency, cancellationToken)
                .ConfigureAwait(false),
            replyTopic,
            startAtEnd: ungrouped || replyTopic);
        if (!_subscriptions.TryAdd(id, subscription))
        {
            throw new InvalidOperationException("Could not register the Kafka subscription.");
        }

        subscription.Disposed += () => _subscriptions.TryRemove(id, out _);
        try
        {
            await subscription.StartAsync(cancellationToken).ConfigureAwait(false);
            return subscription;
        }
        catch
        {
            _subscriptions.TryRemove(id, out _);
            await subscription.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Sends a failed message to the channel configured for dead-letter delivery.
    /// </summary>
    /// <param name="channel">The logical message channel.</param>
    /// <param name="envelope">The transport envelope to process.</param>
    /// <param name="exception">The error that caused the operation to fail.</param>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public ValueTask SendToDeadLetterAsync(
        string channel,
        TransportEnvelope envelope,
        Exception exception,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        return SendToDeadLetterTopicAsync(
            GetTopic(channel),
            envelope,
            exception,
            cancellationToken);
    }

    /// <summary>
    /// Asynchronously releases resources owned by this instance.
    /// </summary>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (var subscription in _subscriptions.Values.ToArray())
        {
            await subscription.DisposeAsync().ConfigureAwait(false);
        }

        _subscriptions.Clear();
        _producer.Flush(_options.ProducerFlushTimeout);
        _producer.Dispose();
        _admin.Dispose();
    }

    /// <summary>
    /// Checks whether the transport is ready to handle messages without mutating application state.
    /// </summary>
    /// <param name="cancellationToken">The token used to cancel the operation.</param>
    /// <returns>A task whose result contains the check readiness async.</returns>
    public async ValueTask<TransportReadinessResult> CheckReadinessAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Volatile.Read(ref _disposed) != 0)
        {
            return TransportReadinessResult.NotReady("The Kafka transport is disposed.");
        }

        if (_subscriptions.Values.Any(static subscription => subscription.IsFaulted))
        {
            return TransportReadinessResult.NotReady("A Kafka subscription is faulted.");
        }

        try
        {
            // The metadata request blocks, which must not hold up the health check's thread.
            var metadata = await Task
                .Run(() => _admin.GetMetadata(TimeSpan.FromSeconds(2)), cancellationToken)
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            return metadata.Brokers.Count > 0
                ? TransportReadinessResult.Ready("Kafka broker metadata is available.")
                : TransportReadinessResult.NotReady("Kafka returned no broker metadata.");
        }
        catch (KafkaException exception)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.ReadinessFailed,
                LogSeverity.Warning,
                "Kafka readiness check failed.",
                exception);
            return TransportReadinessResult.NotReady("Kafka broker metadata is unavailable.");
        }
    }

    private async ValueTask SendToDeadLetterTopicAsync(
        string sourceTopic,
        TransportEnvelope envelope,
        Exception exception,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(exception);
        if (!_options.EnableDeadLetter)
        {
            throw new DeadLetterUnavailableException(
                $"A message of Kafka topic '{sourceTopic}' failed and dead-letter publishing is disabled.",
                exception);
        }

        var deadLetterTopic = sourceTopic + _options.DeadLetterSuffix;
        var deadLetter = _options.DeadLetterEnvelopeFactory.Create(sourceTopic, envelope, exception);
        await EnsureTopicAsync(deadLetterTopic, false, cancellationToken).ConfigureAwait(false);
        await ProduceAsync(
                deadLetterTopic,
                new TransportEnvelope(new MessageHeaders(deadLetter.Headers), deadLetter.Body),
                cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task ProduceAsync(
        string topic,
        TransportEnvelope envelope,
        CancellationToken cancellationToken)
    {
        var headers = new Headers();
        foreach (var header in envelope.Headers)
        {
            headers.Add(header.Key, Encoding.UTF8.GetBytes(header.Value));
        }

        await _producer.ProduceAsync(
                topic,
                new Message<string, byte[]>
                {
                    Key = envelope.Headers[HeaderNames.PartitionKey]!,
                    Value = envelope.Body.ToArray(),
                    Headers = headers
                },
                cancellationToken)
            .ConfigureAwait(false);
    }

    // A consumer beyond the partition count would never receive anything.
    private async Task<int> GetWorkerCountAsync(
        string topic,
        int maxConcurrency,
        CancellationToken cancellationToken)
    {
        if (maxConcurrency == 1)
        {
            return 1;
        }

        try
        {
            var metadata = await Task
                .Run(
                    () => _admin.GetMetadata(topic, _options.SubscriptionStartupTimeout),
                    cancellationToken)
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            var partitions = metadata.Topics
                .FirstOrDefault(candidate => candidate.Topic == topic)?.Partitions.Count ?? 0;
            return partitions > 0 ? Math.Min(maxConcurrency, partitions) : maxConcurrency;
        }
        catch (KafkaException)
        {
            // The partition count is unknown. Idle consumers are harmless.
            return maxConcurrency;
        }
    }

    private async Task EnsureTopicAsync(
        string topic,
        bool replyTopic,
        CancellationToken cancellationToken)
    {
        if (!_options.AutoCreateTopics)
        {
            return;
        }

        var creation = _topics.GetOrAdd(
            topic,
            name => new Lazy<Task>(
                () => CreateTopicAsync(name, replyTopic),
                LazyThreadSafetyMode.ExecutionAndPublication));
        try
        {
            await creation.Value.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            if (_topics.TryGetValue(topic, out var current) &&
                ReferenceEquals(current, creation))
            {
                _topics.TryRemove(topic, out _);
            }

            throw;
        }
    }

    private async Task CreateTopicAsync(string topic, bool replyTopic)
    {
        var specification = new TopicSpecification
        {
            Name = topic,
            // One partition keeps stream items in the order they were sent.
            NumPartitions = replyTopic ? 1 : _options.TopicPartitions,
            ReplicationFactor = _options.TopicReplicationFactor
        };
        if (replyTopic)
        {
            specification.Configs = new Dictionary<string, string>
            {
                ["cleanup.policy"] = "delete",
                ["retention.ms"] = ((long)_options.ReplyTopicRetention.TotalMilliseconds)
                    .ToString(CultureInfo.InvariantCulture)
            };
        }

        try
        {
            await _admin.CreateTopicsAsync([specification]).ConfigureAwait(false);
        }
        catch (CreateTopicsException exception)
            when (exception.Results.All(result => result.Error.Code == ErrorCode.TopicAlreadyExists))
        {
        }
    }

    private async Task RequireReplyTopicAsync(string topic, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            // Asking for one topic also makes a broker that creates topics on demand create it.
            var metadata = await Task
                .Run(() => _admin.GetMetadata(topic, ReplyTopicAppearance), cancellationToken)
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            if (metadata.Topics.Any(
                    candidate => candidate.Topic == topic && candidate.Partitions.Count > 0))
            {
                return;
            }

            if (Stopwatch.GetElapsedTime(started) > ReplyTopicAppearance)
            {
                throw new InvalidOperationException(
                    $"Kafka reply topic '{topic}' does not exist and cannot be created: " +
                    "AutoCreateTopics is false and the broker does not create topics on demand. " +
                    "A reply topic is private to one client instance, so it cannot be provisioned " +
                    "beforehand. Enable AutoCreateTopics to use request/reply or streaming.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken).ConfigureAwait(false);
        }
    }

    internal async Task DeleteReplyTopicAsync(string topic)
    {
        _topics.TryRemove(topic, out _);
        try
        {
            await _admin
                .DeleteTopicsAsync(
                    [topic],
                    new DeleteTopicsOptions
                    {
                        RequestTimeout = ReplyTopicAppearance,
                        OperationTimeout = ReplyTopicAppearance
                    })
                .ConfigureAwait(false);
        }
        catch (DeleteTopicsException exception) when (
            exception.Results.All(result => result.Error.Code == ErrorCode.UnknownTopicOrPart))
        {
        }
        catch (Exception exception)
        {
            _logger.LogEvent(
                AnyProtocolLogEvents.TransportCleanupFailed,
                LogSeverity.Warning,
                "Kafka reply topic '{0}' could not be deleted.",
                exception,
                topic);
        }
    }

    internal ConsumerConfig CreateConsumerConfig(string group, bool startAtEnd)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            ClientId = $"{_options.ClientId}-consumer",
            GroupId = group,
            AutoCommitIntervalMs = CommitIntervalMilliseconds,
            AutoOffsetReset = startAtEnd ? AutoOffsetReset.Latest : AutoOffsetReset.Earliest,
            AllowAutoCreateTopics = _options.AutoCreateTopics
        };
        KafkaProtocolOptionsValidator.ApplyOverrides(config, _options.ConsumerConfig);
        // Not overridable. An offset is stored only after its message was handled, and the client
        // commits stored offsets in the background: a commit per message would limit a partition to
        // one broker round trip per message.
        config.EnableAutoCommit = true;
        config.EnableAutoOffsetStore = false;
        return config;
    }

    private string GetTopic(string channel)
    {
        var topic = string.IsNullOrWhiteSpace(_options.TopicPrefix)
            ? channel
            : $"{_options.TopicPrefix!.Trim('.')}.{channel}";
        if (topic.Length > 249 ||
            topic.Any(character =>
                !char.IsAsciiLetterOrDigit(character) &&
                character is not '.' and not '_' and not '-'))
        {
            throw new ArgumentException(
                $"Channel '{channel}' cannot be mapped to a valid Kafka topic.",
                nameof(channel));
        }

        return topic;
    }

    private static string SanitizeGroup(string value)
        => string.Concat(
            value.Select(character =>
                char.IsAsciiLetterOrDigit(character) || character is '.' or '_' or '-'
                    ? character
                    : '-'));
}
