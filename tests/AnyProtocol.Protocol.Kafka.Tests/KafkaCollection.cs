namespace AnyProtocol.Protocol.Kafka.Tests;

/// <summary>One broker container for every Kafka test class.</summary>
[CollectionDefinition(Name)]
public sealed class KafkaCollection : ICollectionFixture<KafkaFixture>
{
    public const string Name = "kafka";
}
