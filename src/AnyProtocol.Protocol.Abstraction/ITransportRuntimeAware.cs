using AnyProtocol.Logging.Abstraction;

namespace AnyProtocol.Protocol.Abstraction;

/// <summary>
/// Implemented by transports that need services owned by the host, which do not exist yet when the
/// application constructs the transport.
/// </summary>
public interface ITransportRuntimeAware
{
    /// <summary>
    /// Connects the transport to the host. The bus calls this before the first subscription; calling
    /// it again must be harmless.
    /// </summary>
    /// <param name="context">The host services.</param>
    void Attach(TransportRuntimeContext context);
}

/// <summary>Host services made available to a transport.</summary>
/// <param name="LogWriterFactory">The logging writer factory of the host.</param>
public sealed record TransportRuntimeContext(ILogWriterFactory LogWriterFactory);
