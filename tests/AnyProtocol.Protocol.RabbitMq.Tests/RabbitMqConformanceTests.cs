using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.Protocol.RabbitMq.Tests;

[Collection(RabbitMqCollection.Name)]
public sealed class RabbitMqConformanceTests(RabbitMqFixture fixture)
    : TransportConformanceTests
{
    protected override TimeSpan Timeout => TimeSpan.FromSeconds(20);

    protected override IMessagingProtocol CreateTransport() => fixture.CreateTransport();
}
