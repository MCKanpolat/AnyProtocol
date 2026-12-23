using System.Collections.Concurrent;
using AnyProtocol.Abstraction;
using AnyProtocol.Authorization.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Logging.Abstraction;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Serializer.TextJson;
using AnyProtocol.Storage.Abstraction;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace AnyProtocol.Conformance;

/// <summary>
/// Behavior that only shows where the bus and a transport meet. Every scenario runs a real
/// <c>AddAnyProtocol</c> host against the transport under test.
/// </summary>
public abstract class BusConformanceTests
{
    private const string EventChannel = "anyprotocol.event.bus-event";

    /// <summary>Upper bound for anything that should happen "soon" on this transport.</summary>
    protected virtual TimeSpan Timeout => TimeSpan.FromSeconds(10);

    /// <summary>A handler duration longer than the transport's own poll limits.</summary>
    protected virtual TimeSpan LongHandlerDuration => TimeSpan.FromSeconds(1);

    protected abstract BusTopology CreateTopology(BusTopologySettings settings);

    [SkippableFact]
    public async Task Caller_is_authorized_by_its_token_before_the_request_is_read()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        using var serializer = new CountingSerializer();
        await using var server = await BusHost.StartAsync(
            topology.CreateServerTransport(),
            link =>
            {
                link.UseSerializer(serializer);
                link.AddServer<IProtectedBusService, ProtectedBusService>(
                    options => options.UseTransport("bus"));
            },
            configureServices: services =>
                services.AddSingleton<IAuthorizationProvider, TokenAuthorizationProvider>());
        await using var intruder = await StartCallerAsync(topology, "forged-token");

        var fault = await Assert.ThrowsAsync<AnyProtocolFaultException>(
            () => intruder.Get<IProtectedBusService>()
                .CallAsync(new BusRequest("denied"), default)
                .AsTask()
                .WaitAsync(Timeout));

        Assert.Equal("permission_denied", fault.Fault.Code);
        Assert.Equal(0, serializer.RequestReads);

        await using var caller = await StartCallerAsync(topology, TokenAuthorizationProvider.ValidToken);
        var reply = await caller.Get<IProtectedBusService>()
            .CallAsync(new BusRequest("allowed"), default)
            .AsTask()
            .WaitAsync(Timeout);

        Assert.Equal("allowed", reply.Id);
        Assert.Equal(1, serializer.RequestReads);
    }

    private Task<BusHost> StartCallerAsync(BusTopology topology, string token)
        => BusHost.StartAsync(
            topology.CreateClientTransport(),
            link =>
            {
                link.AddClientFilter(new AuthTokenFilter(new FixedTokenProvider(token)));
                link.AddClient<IProtectedBusService>(
                    options => options.UseTransport("bus").WithTimeout(Timeout));
            });

    [SkippableFact]
    public async Task A_service_without_a_handler_publishes_to_every_group_of_another()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var consumer = await BusHost.StartAsync(
            topology.CreateServerTransport(),
            link =>
            {
                link.AddEventHandler<BusEvent, BusEventHandler>(
                    options => options.UseTransport("bus").ConsumerGroup("billing"));
                link.AddEventHandler<BusEvent, BusEventHandler>(
                    options => options.UseTransport("bus").ConsumerGroup("shipping"));
            });
        await using var publisher = await BusHost.StartAsync(
            topology.CreateClientTransport(),
            link => link.AddEventPublisher<BusEvent>(options => options.UseTransport("bus")));
        await Task.Delay(TimeSpan.FromMilliseconds(500));

        await publisher.Get<IEventPublisher<BusEvent>>().PublishAsync(new BusEvent { Id = "both" });

        await EventuallyAsync(
            () => consumer.Probe.AttemptsFor("both") == 2,
            "each group should receive the event");
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        Assert.Equal(2, consumer.Probe.AttemptsFor("both"));
    }

    [SkippableFact]
    public async Task Transient_event_failure_is_retried_until_success()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        if (topology.HasDeadLetter)
        {
            await topology.PrepareDeadLetterAsync(EventChannel);
        }

        await using var hosts = await EventHosts.StartAsync(topology);
        var probe = hosts.Consumer.Probe;
        probe.OnEvent = _ => probe.AttemptsFor("transient") < 3
            ? throw new IOException("transient")
            : Task.CompletedTask;

        await hosts.PublishAsync("transient");

        await EventuallyAsync(() => probe.Handled.Contains("transient"), "the event was never handled");
        Assert.Equal(3, probe.AttemptsFor("transient"));
        var deliveries = probe.Contexts.ToArray();
        Assert.Equal([1, 2, 3], deliveries.Select(static context => context.Attempt));
        var messageId = Assert.Single(deliveries.Select(static context => context.MessageId).Distinct());
        Assert.False(string.IsNullOrWhiteSpace(messageId));
        Assert.All(deliveries, static context =>
        {
            Assert.Equal(EventChannel, context.Channel);
            Assert.Equal(context.MessageId, context.Headers[HeaderNames.MessageId]);
        });
        if (topology.HasDeadLetter)
        {
            Assert.Null(await topology.ReadDeadLetterAsync(EventChannel, TimeSpan.FromSeconds(2)));
        }
    }

    [SkippableFact]
    public async Task Exhausted_event_failure_preserves_body_in_dead_letter()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        Skip.IfNot(topology.HasDeadLetter, "The transport has no dead-letter channel.");
        await topology.PrepareDeadLetterAsync(EventChannel);
        await using var hosts = await EventHosts.StartAsync(topology);
        var probe = hosts.Consumer.Probe;
        probe.OnEvent = _ => throw new IOException("still failing");

        await hosts.PublishAsync("exhausted");
        var deadLetter = await topology.ReadDeadLetterAsync(EventChannel, Timeout);

        Assert.NotNull(deadLetter);
        var expected = await new TextJsonMessageSerializer().SerializeAsync(new BusEvent { Id = "exhausted" });
        Assert.Equal(expected.ToArray(), deadLetter.Body);
        Assert.Equal("5", deadLetter.Headers["cl-dead-letter-attempts"]);
        Assert.Equal(5, probe.AttemptsFor("exhausted"));
    }

    [SkippableFact]
    public async Task Retry_does_not_redeliver_to_other_consumer_groups()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        Skip.IfNot(
            topology.SupportsIndependentServices,
            "The transport cannot run two independent services.");
        await using var failing = await BusHost.StartAsync(
            topology.CreateServerTransport(),
            link => link.AddEventHandler<BusEvent, BusEventHandler>(
                options => options.UseTransport("bus").ConsumerGroup("failing")));
        await using var healthy = await BusHost.StartAsync(
            topology.CreateServerTransport(),
            link => link.AddEventHandler<BusEvent, BusEventHandler>(
                options => options.UseTransport("bus").ConsumerGroup("healthy")));
        failing.Probe.OnEvent = _ => failing.Probe.AttemptsFor("fan-out") < 3
            ? throw new IOException("transient")
            : Task.CompletedTask;

        await healthy.Get<IEventPublisher<BusEvent>>().PublishAsync(new BusEvent { Id = "fan-out" });

        await EventuallyAsync(
            () => failing.Probe.Handled.Contains("fan-out") && healthy.Probe.Handled.Contains("fan-out"),
            "both groups should handle the event");
        await Task.Delay(TimeSpan.FromSeconds(1));
        Assert.Equal(1, healthy.Probe.AttemptsFor("fan-out"));
    }

    [SkippableFact]
    public async Task Dead_letter_publish_failure_does_not_acknowledge()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        Skip.IfNot(topology.HasDeadLetter, "The transport has no dead-letter channel.");
        await topology.PrepareDeadLetterAsync(EventChannel);
        await using var hosts = await EventHosts.StartAsync(
            topology,
            transport => new FlakyDeadLetterTransport(transport, failures: 1));
        var probe = hosts.Consumer.Probe;
        probe.OnEvent = _ => throw new AnyProtocolValidationException(
            new FaultMessage("validation_failed", "invalid"));

        await hosts.PublishAsync("dead-letter-outage");
        var deadLetter = await topology.ReadDeadLetterAsync(EventChannel, Timeout);

        Assert.NotNull(deadLetter);
        Assert.True(probe.AttemptsFor("dead-letter-outage") >= 2, "the message was not redelivered");
    }

    [SkippableFact]
    public async Task Shutdown_during_backoff_returns_the_message_to_the_broker()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        Skip.IfNot(topology.HasDeadLetter, "The transport does not keep messages.");
        var slow = new DeliveryPolicy
        {
            InitialDelay = TimeSpan.FromMinutes(1),
            MaxDelay = TimeSpan.FromMinutes(1)
        };
        await using (var first = await BusHost.StartAsync(
                         topology.CreateServerTransport(),
                         link => link.AddEventHandler<BusEvent, BusEventHandler>(
                             options => options.UseTransport("bus").ConsumerGroup("workers").WithDelivery(slow))))
        {
            first.Probe.OnEvent = _ => throw new IOException("transient");
            await first.Get<IEventPublisher<BusEvent>>().PublishAsync(new BusEvent { Id = "backoff" });
            await EventuallyAsync(() => first.Probe.AttemptsFor("backoff") == 1, "the event was not attempted");

            await first.StopAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(20));
        }

        await using var second = await BusHost.StartAsync(
            topology.CreateServerTransport(),
            link => link.AddEventHandler<BusEvent, BusEventHandler>(
                options => options.UseTransport("bus").ConsumerGroup("workers")));

        await EventuallyAsync(() => second.Probe.Handled.Contains("backoff"), "the message was lost");
    }

    [SkippableFact]
    public async Task Inbox_waits_for_a_live_owner_and_takes_over_a_dead_one()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        var store = new ForeignLeaseStore(new InMemoryMessageDeduplicationStore("inbox"));
        await using var hosts = await EventHosts.StartAsync(
            topology,
            configure: link => link.AddServerFilter(new InboxDeduplicationFilter(
                new InboxDeduplicationOptions { StoreName = "inbox", LeaseDuration = TimeSpan.FromSeconds(2) })),
            configureServices: services => services.AddSingleton<IMessageDeduplicationStore>(store));
        var probe = hosts.Consumer.Probe;

        // The previous owner took the lease and died without completing or releasing it.
        store.NextOwners.Enqueue(async (inner, key) =>
            await inner.TryAcquireAsync(key, TimeSpan.FromSeconds(2)));
        await hosts.PublishAsync("abandoned");
        await EventuallyAsync(
            () => probe.Handled.Contains("abandoned"),
            "the message of a dead owner was lost");

        // The other owner is alive and finishes while this delivery waits.
        var ownerFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.NextOwners.Enqueue(async (inner, key) =>
        {
            var lease = await inner.TryAcquireAsync(key, TimeSpan.FromSeconds(30));
            _ = Task.Run(async () =>
            {
                await Task.Delay(TimeSpan.FromSeconds(1));
                await inner.CompleteAsync(lease.Lease!.Value, TimeSpan.FromMinutes(1));
                ownerFinished.TrySetResult();
            });
        });
        await hosts.PublishAsync("owned-elsewhere");
        await ownerFinished.Task.WaitAsync(Timeout);
        await hosts.PublishAsync("afterwards");

        await EventuallyAsync(() => probe.Handled.Contains("afterwards"), "the subscription stopped");
        Assert.Equal(1, probe.AttemptsFor("abandoned"));
        Assert.Equal(0, probe.AttemptsFor("owned-elsewhere"));
    }

    [SkippableFact]
    public async Task Subscription_survives_a_handler_longer_than_the_poll_interval()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await EventHosts.StartAsync(topology);
        var probe = hosts.Consumer.Probe;
        probe.OnEvent = e => e.Id == "slow" ? Task.Delay(LongHandlerDuration) : Task.CompletedTask;

        await hosts.PublishAsync("fast");
        await EventuallyAsync(() => probe.Handled.Contains("fast"), "the first event was not handled");
        await hosts.PublishAsync("slow");
        await EventuallyAsync(
            () => probe.Handled.Contains("slow"),
            "the slow event was not handled",
            LongHandlerDuration + Timeout);
        for (var index = 0; index < 3; index++)
        {
            await hosts.PublishAsync($"later-{index}");
        }

        await EventuallyAsync(
            () => Enumerable.Range(0, 3).All(index => probe.Handled.Contains($"later-{index}")),
            "messages after the slow handler were not processed");
    }

    [SkippableFact]
    public async Task Faulted_subscription_reports_not_ready()
    {
        await using var topology = CreateTopology(new BusTopologySettings { DeadLetterEnabled = false });
        Skip.IfNot(topology.HasDeadLetter, "The transport cannot fault a subscription.");
        await using var hosts = await EventHosts.StartAsync(topology);
        var probe = hosts.Consumer.Probe;
        probe.OnEvent = _ => throw new AnyProtocolValidationException(
            new FaultMessage("validation_failed", "invalid"));

        await hosts.PublishAsync("cannot-dead-letter");

        var readiness = (ITransportReadiness)hosts.Consumer.Transport;
        await EventuallyAsync(
            async () => (await readiness.CheckReadinessAsync()).State == TransportReadinessState.NotReady,
            "the faulted subscription was not reported");
        Assert.True(probe.Logs.Contains(1800), "the fault was not logged");
    }

    [SkippableFact]
    public async Task Full_inbound_queue_does_not_block_replies()
    {
        await using var topology = CreateTopology(new BusTopologySettings { QueueCapacity = 4 });
        await using var hosts = await RpcHosts.StartAsync(topology, Timeout);
        var client = hosts.Client;
        await client.EchoAsync(new BusRequest("warm-up"), default);

        var replies = await Task.WhenAll(Enumerable.Range(0, 30)
            .Select(index => client.EchoAsync(new BusRequest($"burst-{index}", 5), default).AsTask()))
            .WaitAsync(Timeout + Timeout);

        Assert.Equal(30, replies.Length);
    }

    [SkippableFact]
    public async Task Abandoned_stream_does_not_affect_later_streams()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await RpcHosts.StartAsync(topology, Timeout);
        var client = hosts.Client;

        await foreach (var _ in client.StreamAsync(new BusRequest("abandoned", Count: 200), default))
        {
            // Let the client buffer fill before leaving.
            await Task.Delay(300);
            break;
        }

        await Task.Delay(500);
        for (var attempt = 0; attempt < 3; attempt++)
        {
            var items = 0;
            await foreach (var _ in client.StreamAsync(new BusRequest($"later-{attempt}", Count: 5), default))
            {
                items++;
            }

            Assert.Equal(5, items);
        }
    }

    [SkippableFact]
    public async Task Configured_concurrency_is_honored()
    {
        const int concurrency = 4;
        await using var topology = CreateTopology(new BusTopologySettings { Partitions = concurrency });
        await using var hosts = await EventHosts.StartAsync(topology, eventConcurrency: concurrency);
        var probe = hosts.Consumer.Probe;
        var active = 0;
        var saturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        probe.OnEvent = async _ =>
        {
            if (Interlocked.Increment(ref active) == concurrency)
            {
                saturated.TrySetResult();
            }

            try
            {
                await saturated.Task;
            }
            finally
            {
                Interlocked.Decrement(ref active);
            }
        };

        // Enough messages that every partition of a partitioned transport receives some.
        for (var index = 0; index < 40; index++)
        {
            await hosts.PublishAsync($"parallel-{index}");
        }

        try
        {
            await saturated.Task.WaitAsync(Timeout);
        }
        finally
        {
            saturated.TrySetResult();
        }
    }

    [SkippableFact]
    public async Task Expired_request_is_not_executed()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await RpcHosts.StartAsync(topology, Timeout);
        await hosts.Client.EchoAsync(new BusRequest("warm-up"), default);

        await using var raw = topology.CreateClientTransport();
        var method = new ContractDescriptorFactory()
            .CreateRuntimeCompatible(typeof(IBusService))
            .Methods.Single(candidate => candidate.MethodName == nameof(IBusService.EchoAsync));
        var headers = new MessageHeaders
        {
            [HeaderNames.MessageId] = Guid.NewGuid().ToString("N"),
            [HeaderNames.CorrelationId] = Guid.NewGuid().ToString("N"),
            [HeaderNames.MessageType] = nameof(MessageType.Request),
            [HeaderNames.Channel] = method.Channel,
            [HeaderNames.Contract] = method.ContractName,
            [HeaderNames.Method] = method.MethodName,
            [HeaderNames.ReplyTo] = "bus-conformance-nobody",
            [HeaderNames.Deadline] = DateTimeOffset.UtcNow.AddMinutes(-1).ToString("O")
        };
        var body = await new TextJsonMessageSerializer().SerializeAsync(new BusRequest("expired"));
        await ((ISendTransport)raw).SendAsync(method.Channel, new TransportEnvelope(headers, body));
        await hosts.Client.EchoAsync(new BusRequest("in-time"), default);
        await Task.Delay(TimeSpan.FromSeconds(1));

        Assert.Equal(1, hosts.Server.Probe.RequestsFor("in-time"));
        Assert.Equal(0, hosts.Server.Probe.RequestsFor("expired"));
    }

    [SkippableFact]
    public async Task Timed_out_idempotent_request_is_retried()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await RpcHosts.StartAsync(
            topology,
            TimeSpan.FromSeconds(12),
            retries: 2);
        var probe = hosts.Server.Probe;
        probe.OnRequest = (request, _) => request.Id == "slow-once" && probe.RequestsFor("slow-once") == 1
            ? Task.Delay(TimeSpan.FromSeconds(8))
            : Task.CompletedTask;
        await hosts.Client.EchoAsync(new BusRequest("warm-up"), default);

        var reply = await hosts.Client.EchoAsync(new BusRequest("slow-once"), default);

        Assert.Equal("slow-once", reply.Id);
        Assert.Equal(2, probe.RequestsFor("slow-once"));
    }

    [SkippableFact]
    public async Task In_flight_handler_can_publish_during_drain()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await RpcHosts.StartAsync(topology, Timeout, serverHandlesEvents: true);
        var probe = hosts.Server.Probe;
        await hosts.Client.EchoAsync(new BusRequest("warm-up"), default);

        var call = hosts.Client.PublishDuringDrainAsync(new BusRequest("drain", 500), default).AsTask();
        await probe.DrainStarted.Task.WaitAsync(Timeout);
        var stop = hosts.Server.StopAsync().AsTask();
        var failure = await probe.DrainPublish.Task.WaitAsync(Timeout);
        await stop.WaitAsync(Timeout);
        _ = call.ContinueWith(static task => task.Exception, TaskScheduler.Default);

        Assert.Null(failure);
    }

    [SkippableFact]
    public async Task Shared_correlation_id_supports_concurrent_calls()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        var observed = new ConcurrentQueue<string?>();
        await using var hosts = await RpcHosts.StartAsync(
            topology,
            Timeout,
            configureClient: link => link.AddClientFilter(new SharedCorrelationFilter("order-42")),
            configureServer: link => link.AddServerFilter(new CorrelationRecorder(observed)));
        var client = hosts.Client;

        var replies = await Task.WhenAll(Enumerable.Range(0, 3)
            .Select(index => client.EchoAsync(new BusRequest($"shared-{index}", 100), default).AsTask()));
        var items = 0;
        await foreach (var _ in client.StreamAsync(new BusRequest("shared-stream", Count: 3), default))
        {
            items++;
        }

        Assert.Equal(["shared-0", "shared-1", "shared-2"], replies.Select(reply => reply.Id));
        Assert.Equal(3, items);
        Assert.All(observed, value => Assert.Equal("order-42", value));
        Assert.Equal(4, observed.Count);
    }

    [SkippableFact]
    public async Task Ungrouped_subscription_does_not_replay_history()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var publisher = await BusHost.StartAsync(
            topology.CreateClientTransport(),
            link => link.AddEventHandler<BusEvent, BusEventHandler>(options => options.UseTransport("bus")));
        var events = publisher.Get<IEventPublisher<BusEvent>>();

        await using (var first = await StartUngroupedConsumerAsync(topology))
        {
            for (var index = 0; index < 3; index++)
            {
                await events.PublishAsync(new BusEvent { Id = $"old-{index}" });
            }

            await EventuallyAsync(() => first.Probe.Handled.Count >= 3, "the first run received nothing");
        }

        await using var second = await StartUngroupedConsumerAsync(topology);
        await events.PublishAsync(new BusEvent { Id = "new" });
        await EventuallyAsync(() => second.Probe.Handled.Contains("new"), "the new event was not received");
        await Task.Delay(TimeSpan.FromSeconds(1));

        Assert.Equal(["new"], second.Probe.Handled);
    }

    [SkippableFact]
    public async Task A_stream_nobody_reads_does_not_hold_back_another()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await StartStreamHostsAsync(topology);
        await using var stalled = hosts.Client
            .StreamAsync(new BusRequest("stalled", Count: 200), default)
            .GetAsyncEnumerator();
        Assert.True(await stalled.MoveNextAsync().AsTask().WaitAsync(Timeout));

        var others = await ReadAllAsync(
                hosts.Get<IBusFeed>().WatchAsync(new BusRequest("other", Count: 100), default))
            .WaitAsync(Timeout);

        Assert.Equal(100, others.Count);
        var rest = 1;
        while (await stalled.MoveNextAsync().AsTask().WaitAsync(Timeout))
        {
            rest++;
        }

        Assert.Equal(200, rest);
    }

    [SkippableFact]
    public async Task Leaving_a_stream_stops_its_handler()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await StartStreamHostsAsync(topology);

        await foreach (var _ in hosts.Client.StreamAsync(new BusRequest("left", Count: 100_000), default))
        {
            break;
        }

        await EventuallyAsync(
            () => hosts.Server.Probe.EndedStreams.ContainsKey("left"),
            "the handler kept running",
            TimeSpan.FromSeconds(2));
        Assert.True(hosts.Server.Probe.EndedStreams["left"]);
    }

    [SkippableFact]
    public async Task Cancelling_a_stream_before_its_first_item_stops_the_handler()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await StartStreamHostsAsync(topology);
        using var cancellation = new CancellationTokenSource();
        var reading = ReadAllAsync(
            hosts.Client.StreamAsync(new BusRequest("silent", Count: -1), cancellation.Token));
        await EventuallyAsync(
            () => hosts.Server.Probe.StartedStreams.Contains("silent"),
            "the handler never started");

        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reading.WaitAsync(Timeout));
        await EventuallyAsync(
            () => hosts.Server.Probe.EndedStreams.ContainsKey("silent"),
            "the handler kept running",
            TimeSpan.FromSeconds(2));
    }

    [SkippableFact]
    public async Task A_long_stream_arrives_whole_and_in_order()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await StartStreamHostsAsync(topology, timeout: TimeSpan.FromMinutes(5));

        var items = await ReadAllAsync(
            hosts.Client.StreamAsync(new BusRequest("long", Count: 10_000), default));

        Assert.Equal(
            Enumerable.Range(0, 10_000).Select(static index => $"long-{index}"),
            items.Select(static item => item.Id));
    }

    [SkippableFact]
    public async Task A_stream_whose_consumer_stopped_reading_is_closed()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await StartStreamHostsAsync(topology, idleTimeout: TimeSpan.FromSeconds(2));
        await using var abandoned = hosts.Client
            .StreamAsync(new BusRequest("abandoned", Count: 1_000), default)
            .GetAsyncEnumerator();
        Assert.True(await abandoned.MoveNextAsync().AsTask().WaitAsync(Timeout));

        await EventuallyAsync(
            () => hosts.Server.Probe.EndedStreams.ContainsKey("abandoned"),
            "the handler was not stopped");

        Assert.True(hosts.Server.Probe.Logs.Contains(AnyProtocolLogEvents.StreamAbandoned));
        var fault = await Assert.ThrowsAsync<AnyProtocolFaultException>(async () =>
        {
            while (await abandoned.MoveNextAsync().AsTask().WaitAsync(Timeout))
            {
            }
        });
        Assert.Equal("stream_idle_timeout", fault.Fault.Code);
    }

    [SkippableFact]
    public async Task A_slow_consumer_that_keeps_reading_gets_the_whole_stream()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var hosts = await StartStreamHostsAsync(
            topology,
            timeout: TimeSpan.FromMinutes(1),
            idleTimeout: TimeSpan.FromSeconds(3));
        var count = 0;

        await foreach (var _ in hosts.Client.StreamAsync(new BusRequest("slow", Count: 40), default))
        {
            count++;
            await Task.Delay(TimeSpan.FromMilliseconds(250));
        }

        Assert.Equal(40, count);
    }

    private Task<RpcHosts> StartStreamHostsAsync(
        BusTopology topology,
        TimeSpan? timeout = null,
        TimeSpan? idleTimeout = null)
        => RpcHosts.StartAsync(
            topology,
            timeout ?? Timeout,
            configureClient: link => link.AddClient<IBusFeed>(
                options => options.UseTransport("bus").WithTimeout(timeout ?? Timeout)),
            configureServer: link => link.AddServer<IBusFeed, BusFeed>(options =>
            {
                options.UseTransport("bus");
                if (idleTimeout is { } value)
                {
                    options.WithStreamIdleTimeout(value);
                }
            }),
            streamIdleTimeout: idleTimeout);

    private static async Task<List<BusReply>> ReadAllAsync(IAsyncEnumerable<BusReply> stream)
    {
        var items = new List<BusReply>();
        await foreach (var item in stream)
        {
            items.Add(item);
        }

        return items;
    }

    private static async Task<BusHost> StartUngroupedConsumerAsync(BusTopology topology)
    {
        var host = await BusHost.StartAsync(
            topology.CreateServerTransport(),
            link => link.AddEventHandler<BusEvent, BusEventHandler>(options => options.UseTransport("bus")));
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        return host;
    }

    protected Task EventuallyAsync(Func<bool> condition, string failure, TimeSpan? timeout = null)
        => EventuallyAsync(() => Task.FromResult(condition()), failure, timeout);

    protected async Task EventuallyAsync(
        Func<Task<bool>> condition,
        string failure,
        TimeSpan? timeout = null)
    {
        var limit = timeout ?? Timeout;
        var started = System.Diagnostics.Stopwatch.StartNew();
        while (!await condition())
        {
            if (started.Elapsed > limit)
            {
                Assert.Fail($"Timed out after {limit}: {failure}.");
            }

            await Task.Delay(50);
        }
    }

    private sealed class SharedCorrelationFilter(string correlationId) : IMessageFilter
    {
        public ValueTask InvokeAsync(IMessageContext context, MessageFilterDelegate next)
        {
            context.Headers[HeaderNames.CorrelationId] = correlationId;
            return next(context);
        }
    }

    private sealed class CorrelationRecorder(ConcurrentQueue<string?> observed) : IMessageFilter
    {
        public ValueTask InvokeAsync(IMessageContext context, MessageFilterDelegate next)
        {
            observed.Enqueue(context.Headers[HeaderNames.CorrelationId]);
            return next(context);
        }
    }

    /// <summary>A publishing side and a consuming side; one host where the transport allows it.</summary>
    private sealed class EventHosts(BusHost publisher, BusHost consumer) : IAsyncDisposable
    {
        public BusHost Consumer { get; } = consumer;

        public static async Task<EventHosts> StartAsync(
            BusTopology topology,
            Func<IMessagingProtocol, IMessagingProtocol>? wrap = null,
            Action<LinkBuilder>? configure = null,
            Action<IServiceCollection>? configureServices = null,
            int eventConcurrency = 1)
        {
            void Link(LinkBuilder link)
            {
                link.AddEventHandler<BusEvent, BusEventHandler>(
                    options => options
                        .UseTransport("bus")
                        .ConsumerGroup("workers")
                        .WithConcurrency(eventConcurrency));
                configure?.Invoke(link);
            }

            var serverTransport = topology.CreateServerTransport();
            var consumer = await BusHost.StartAsync(
                wrap?.Invoke(serverTransport) ?? serverTransport,
                Link,
                configureServices: configureServices);
            if (!topology.SeparateClientHost)
            {
                return new EventHosts(consumer, consumer);
            }

            var publisher = await BusHost.StartAsync(
                topology.CreateClientTransport(),
                Link,
                configureServices: configureServices);
            await Task.Delay(TimeSpan.FromMilliseconds(500));
            return new EventHosts(publisher, consumer);
        }

        public ValueTask PublishAsync(string id)
            => publisher.Get<IEventPublisher<BusEvent>>().PublishAsync(new BusEvent { Id = id });

        public async ValueTask DisposeAsync()
        {
            if (!ReferenceEquals(publisher, Consumer))
            {
                await publisher.DisposeAsync();
            }

            await Consumer.DisposeAsync();
        }
    }

    private sealed class RpcHosts(BusHost client, BusHost server) : IAsyncDisposable
    {
        public BusHost Server { get; } = server;

        public IBusService Client => client.Get<IBusService>();

        public T Get<T>() where T : notnull => client.Get<T>();

        public static async Task<RpcHosts> StartAsync(
            BusTopology topology,
            TimeSpan timeout,
            int retries = 1,
            bool serverHandlesEvents = false,
            Action<LinkBuilder>? configureClient = null,
            Action<LinkBuilder>? configureServer = null,
            TimeSpan? streamIdleTimeout = null)
        {
            void Server(LinkBuilder link)
            {
                link.AddServer<IBusService, BusService>(options =>
                {
                    options.UseTransport("bus");
                    if (streamIdleTimeout is { } value)
                    {
                        options.WithStreamIdleTimeout(value);
                    }
                });
                if (serverHandlesEvents)
                {
                    link.AddEventHandler<BusEvent, BusEventHandler>(
                        options => options.UseTransport("bus").ConsumerGroup("workers"));
                }

                configureServer?.Invoke(link);
            }

            void Client(LinkBuilder link)
            {
                link.AddClient<IBusService>(options =>
                    options.UseTransport("bus").WithTimeout(timeout).WithRetry(retries));
                configureClient?.Invoke(link);
            }

            if (!topology.SeparateClientHost)
            {
                var host = await BusHost.StartAsync(
                    topology.CreateServerTransport(),
                    link =>
                    {
                        Server(link);
                        Client(link);
                    });
                return new RpcHosts(host, host);
            }

            var serverHost = await BusHost.StartAsync(topology.CreateServerTransport(), Server);
            var clientHost = await BusHost.StartAsync(topology.CreateClientTransport(), Client);
            await Task.Delay(TimeSpan.FromMilliseconds(500));
            return new RpcHosts(clientHost, serverHost);
        }

        public async ValueTask DisposeAsync()
        {
            if (!ReferenceEquals(client, Server))
            {
                await client.DisposeAsync();
            }

            await Server.DisposeAsync();
        }
    }
}
