using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.Protocol.InMemory.Tests;

public sealed class InMemoryBusConformanceTests : BusConformanceTests
{
    protected override BusTopology CreateTopology(BusTopologySettings settings)
        => new Topology(settings);

    private sealed class Topology : BusTopology
    {
        private readonly InMemoryMessagingProtocol _broker;

        public Topology(BusTopologySettings settings)
        {
            var options = new InMemoryProtocolOptions();
            _broker = new InMemoryMessagingProtocol(
                settings.QueueCapacity is { } capacity
                    ? options with { SubscriptionQueueCapacity = capacity }
                    : options);
        }

        public override IMessagingProtocol CreateServerTransport() => new Shared(_broker);

        public override ValueTask DisposeAsync() => _broker.DisposeAsync();

        // Every host of one scenario uses the same process-local broker, so no host may dispose it.
        private sealed class Shared(IMessagingProtocol inner) : DelegatingTransport(inner)
        {
            public override ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
