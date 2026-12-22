namespace AnyProtocol.Protocol.RabbitMq.Tests;

/// <summary>One broker container for every RabbitMQ test class.</summary>
[CollectionDefinition(Name)]
public sealed class RabbitMqCollection : ICollectionFixture<RabbitMqFixture>
{
    public const string Name = "rabbitmq";
}
