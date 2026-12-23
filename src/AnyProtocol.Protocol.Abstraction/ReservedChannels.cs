namespace AnyProtocol.Protocol.Abstraction;

/// <summary>The channel prefixes the framework keeps for itself. Applications must not use them.</summary>
public static class ReservedChannels
{
    /// <summary>The prefix of the private channel on which one client receives its replies.</summary>
    public const string ReplyPrefix = "_anyprotocol.reply.";

    /// <summary>The prefix of the private channel on which one client receives stream items.</summary>
    public const string StreamPrefix = "_anyprotocol.stream.";

    /// <summary>Gets whether a channel is private to one client and ends with it.</summary>
    /// <param name="channel">The logical message channel.</param>
    /// <returns>true for reply and stream channels.</returns>
    public static bool IsPrivateToClient(string channel)
    {
        ArgumentNullException.ThrowIfNull(channel);
        return channel.StartsWith(ReplyPrefix, StringComparison.Ordinal) ||
               channel.StartsWith(StreamPrefix, StringComparison.Ordinal);
    }
}
