using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.Protocol.ZeroMq.Tests;

public sealed class ZeroMqBusConformanceTests : BusConformanceTests
{
    protected override BusTopology CreateTopology(BusTopologySettings settings)
        => new Topology(settings);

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
