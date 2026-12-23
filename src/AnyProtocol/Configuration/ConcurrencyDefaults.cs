using AnyProtocol.Protocol.Abstraction;

namespace AnyProtocol.Configuration;

/// <summary>How many handlers a subscription runs at once when the registration does not say.</summary>
internal static class ConcurrencyDefaults
{
    public const int Rpc = 8;

    public const int Event = 1;

    /// <summary>The value a registration asks for, or null when any value suits it.</summary>
    public static int? Stated(int? configured, TransportOrdering ordering)
        => configured ?? (ordering == TransportOrdering.PerChannel ? 1 : null);
}
