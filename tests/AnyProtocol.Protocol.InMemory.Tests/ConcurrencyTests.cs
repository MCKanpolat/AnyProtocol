using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using Xunit;

namespace AnyProtocol.Protocol.InMemory.Tests;

public sealed class ConcurrencyTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(null, 8)]
    [InlineData(10, 10)]
    [InlineData(1, 1)]
    public async Task Rpc_handlers_run_with_the_configured_concurrency(int? configured, int expected)
    {
        await using var host = await BusHost.StartAsync(
            new InMemoryMessagingProtocol(),
            link =>
            {
                link.AddServer<IBusService, BusService>(options =>
                {
                    options.UseTransport("bus");
                    if (configured is { } value)
                    {
                        options.WithConcurrency(value);
                    }
                });
                link.AddClient<IBusService>(options => options.UseTransport("bus"));
            });
        var gate = new Gate(expected);
        host.Probe.OnRequest = (_, _) => gate.EnterAsync();

        var calls = Enumerable.Range(0, expected + 4)
            .Select(index => host.Get<IBusService>()
                .EchoAsync(new BusRequest($"request-{index}"), default)
                .AsTask())
            .ToArray();
        await gate.VerifyAsync();
        await Task.WhenAll(calls).WaitAsync(Timeout);
    }

    [Theory]
    [InlineData(null, 1)]
    [InlineData(4, 4)]
    public async Task Event_handlers_run_with_the_configured_concurrency(int? configured, int expected)
    {
        await using var host = await BusHost.StartAsync(
            new InMemoryMessagingProtocol(),
            link => link.AddEventHandler<BusEvent, BusEventHandler>(options =>
            {
                options.UseTransport("bus");
                if (configured is { } value)
                {
                    options.WithConcurrency(value);
                }
            }));
        var gate = new Gate(expected);
        host.Probe.OnEvent = _ => gate.EnterAsync();

        for (var index = 0; index < expected + 4; index++)
        {
            await host.Get<IEventPublisher<BusEvent>>()
                .PublishAsync(new BusEvent { Id = $"event-{index}" });
        }

        await gate.VerifyAsync();
    }

    [Fact]
    public void Per_channel_ordering_rejects_concurrent_handlers()
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Build(link =>
            link.AddEventHandler<BusEvent, BusEventHandler>(options => options
                .UseTransport("bus")
                .RequireOrdering(TransportOrdering.PerChannel)
                .WithConcurrency(2))));

        Assert.Contains("ordering", exception.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Contracts_of_one_channel_must_agree_on_the_concurrency()
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Build(link =>
        {
            link.AddServer<IFirstSharedService, SharedChannelService>(
                options => options.UseTransport("bus").WithConcurrency(2));
            link.AddServer<ISecondSharedService, SharedChannelService>(
                options => options.UseTransport("bus").WithConcurrency(3));
        }));

        Assert.Contains("concurrency", exception.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Concurrency_must_be_positive()
        => Assert.Throws<ArgumentOutOfRangeException>(() => Build(link =>
            link.AddEventHandler<BusEvent, BusEventHandler>(
                options => options.UseTransport("bus").WithConcurrency(0))));

    private static void Build(Action<LinkBuilder> configure)
    {
        var link = new LinkBuilder();
        link.UseSerializer(new AnyProtocol.Serializer.TextJson.TextJsonMessageSerializer());
        link.AddTransport("bus", new InMemoryMessagingProtocol());
        configure(link);
        link.Build();
    }

    /// <summary>Holds handlers until the expected number runs, and counts any beyond it.</summary>
    private sealed class Gate(int expected)
    {
        private readonly TaskCompletionSource _saturated =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _active;
        private int _peak;

        public async Task EnterAsync()
        {
            var active = Interlocked.Increment(ref _active);
            InterlockedMax(ref _peak, active);
            if (active == expected)
            {
                _saturated.TrySetResult();
            }

            try
            {
                await _release.Task;
            }
            finally
            {
                Interlocked.Decrement(ref _active);
            }
        }

        public async Task VerifyAsync()
        {
            try
            {
                await _saturated.Task.WaitAsync(Timeout);

                // Room for one handler too many to show up.
                await Task.Delay(200);
                Assert.Equal(expected, Volatile.Read(ref _peak));
            }
            finally
            {
                _release.TrySetResult();
            }
        }

        private static void InterlockedMax(ref int target, int value)
        {
            int current;
            while ((current = Volatile.Read(ref target)) < value &&
                   Interlocked.CompareExchange(ref target, value, current) != current)
            {
            }
        }
    }
}

public interface IFirstSharedService
{
    [Channel("shared-concurrency")]
    ValueTask<BusReply> PingAsync(BusRequest request, CancellationToken cancellationToken);
}

public interface ISecondSharedService
{
    [Channel("shared-concurrency")]
    ValueTask<BusReply> PingAsync(BusRequest request, CancellationToken cancellationToken);
}

public sealed class SharedChannelService : IFirstSharedService, ISecondSharedService
{
    public ValueTask<BusReply> PingAsync(BusRequest request, CancellationToken cancellationToken)
        => ValueTask.FromResult(new BusReply(request.Id));
}
