using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.Protocol.ZeroMq.Tests;

public sealed class ZeroMqBusConformanceTests : BusConformanceTests
{
    protected override BusTopology CreateTopology(BusTopologySettings settings)
        => new Topology(settings);

    [Fact]
    public async Task Burst_of_calls_does_not_leave_the_transport_stuck()
    {
        await using var topology = CreateTopology(new BusTopologySettings());
        await using var server = await BusHost.StartAsync(
            topology.CreateServerTransport(),
            link => link.AddServer<IBusService, BusService>(options => options.UseTransport("bus")));
        await using var client = await BusHost.StartAsync(
            topology.CreateClientTransport(),
            link => link.AddClient<IBusService>(
                options => options.UseTransport("bus").WithTimeout(TimeSpan.FromSeconds(10))));
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        var service = client.Get<IBusService>();

        var burst = Enumerable.Range(0, 3_000)
            .Select(index => service.EchoAsync(new BusRequest($"burst-{index}"), default).AsTask())
            .ToArray();
        // Delivery is at most once, so single calls of the burst may be lost.
        await ((Task)Task.WhenAll(burst))
            .WaitAsync(TimeSpan.FromSeconds(30))
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        var reply = await service.EchoAsync(new BusRequest("afterwards"), default)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(15));
        Assert.Equal("afterwards", reply.Id);
    }

    private sealed class Topology : BusTopology
    {
        private readonly string _router = $"tcp://127.0.0.1:{GetFreeTcpPort()}";
        private readonly string _publisher = $"tcp://127.0.0.1:{GetFreeTcpPort()}";
        private readonly BusTopologySettings _settings;

        public Topology(BusTopologySettings settings) => _settings = settings;

        public override bool SeparateClientHost => true;

        public override bool SupportsIndependentServices => false;

        public override IMessagingProtocol CreateServerTransport() => Create(ZeroMqRole.Server);

        public override IMessagingProtocol CreateClientTransport() => Create(ZeroMqRole.Client);

        private ZeroMqMessagingProtocol Create(ZeroMqRole role)
            => new(new ZeroMqProtocolOptions
            {
                Role = role,
                RouterEndpoint = _router,
                PublisherEndpoint = _publisher,
                SubscriptionQueueCapacity = _settings.QueueCapacity ?? 1_000
            });
    }
}
