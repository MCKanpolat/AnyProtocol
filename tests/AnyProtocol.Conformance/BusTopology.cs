using System.Net;
using System.Net.Sockets;
using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.Conformance;

/// <summary>Settings a bus scenario needs from the broker side.</summary>
public sealed record BusTopologySettings
{
    public int? QueueCapacity { get; init; }

    public int Partitions { get; init; } = 1;

    public bool DeadLetterEnabled { get; init; } = true;
}

/// <summary>One dead-letter record read back from a broker.</summary>
public sealed record DeadLetterRecord(IReadOnlyDictionary<string, string> Headers, byte[] Body);

/// <summary>Builds the transports of one isolated broker namespace.</summary>
public abstract class BusTopology : IAsyncDisposable
{
    /// <summary>Whether client and server roles need separate transports, and so separate hosts.</summary>
    public virtual bool SeparateClientHost => false;

    /// <summary>Whether two services can consume the same channel independently.</summary>
    public virtual bool SupportsIndependentServices => true;

    public virtual bool HasDeadLetter => false;

    public abstract IMessagingProtocol CreateServerTransport();

    public virtual IMessagingProtocol CreateClientTransport() => CreateServerTransport();

    /// <summary>Makes sure dead letters of <paramref name="channel"/> are retained.</summary>
    public virtual ValueTask PrepareDeadLetterAsync(string channel) => ValueTask.CompletedTask;

    public virtual ValueTask<DeadLetterRecord?> ReadDeadLetterAsync(string channel, TimeSpan timeout)
        => throw new NotSupportedException("This transport has no dead-letter channel.");

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    protected static int GetFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
