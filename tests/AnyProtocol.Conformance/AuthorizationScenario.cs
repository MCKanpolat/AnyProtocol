using AnyProtocol.Abstraction;
using AnyProtocol.Authorization.Abstraction;
using AnyProtocol.Serializer.Abstraction;
using AnyProtocol.Serializer.TextJson;

namespace AnyProtocol.Conformance;

[RequirePermission("bus.call")]
public interface IProtectedBusService
{
    ValueTask<BusReply> CallAsync(BusRequest request, CancellationToken cancellationToken);
}

public sealed class ProtectedBusService : IProtectedBusService
{
    public ValueTask<BusReply> CallAsync(BusRequest request, CancellationToken cancellationToken)
        => ValueTask.FromResult(new BusReply(request.Id));
}

/// <summary>Allows the caller that sent the expected token.</summary>
public sealed class TokenAuthorizationProvider : IAuthorizationProvider
{
    public const string ValidToken = "valid-token";

    public ValueTask<bool> CheckPermissionsAsync(
        AuthorizationContext context,
        CancellationToken cancellationToken = default)
        => ValueTask.FromResult(
            context.Headers[HeaderNames.AuthToken] == ValidToken &&
            context.Permissions.Contains("bus.call") &&
            context.Method.MethodName == nameof(IProtectedBusService.CallAsync) &&
            !string.IsNullOrWhiteSpace(context.Protocol));
}

public sealed class FixedTokenProvider(string token) : IAuthTokenProvider
{
    public ValueTask<string?> GetTokenAsync(CancellationToken cancellationToken = default)
        => ValueTask.FromResult<string?>(token);
}

/// <summary>Counts how often a request body is read.</summary>
public sealed class CountingSerializer : IMessageSerializer
{
    private readonly TextJsonMessageSerializer _inner = new();
    private int _requestReads;

    public int RequestReads => Volatile.Read(ref _requestReads);

    public ReadOnlyMemory<byte> Serialize<T>(T data) => _inner.Serialize(data);

    public ValueTask<ReadOnlyMemory<byte>> SerializeAsync<T>(
        T data,
        CancellationToken cancellationToken = default)
        => _inner.SerializeAsync(data, cancellationToken);

    public ReadOnlyMemory<byte> Serialize(Type type, object data) => _inner.Serialize(type, data);

    public ValueTask<ReadOnlyMemory<byte>> SerializeAsync(
        Type type,
        object data,
        CancellationToken cancellationToken = default)
        => _inner.SerializeAsync(type, data, cancellationToken);

    public T? Deserialize<T>(ReadOnlyMemory<byte> bytes)
    {
        Count(typeof(T));
        return _inner.Deserialize<T>(bytes);
    }

    public ValueTask<T?> DeserializeAsync<T>(
        ReadOnlyMemory<byte> bytes,
        CancellationToken cancellationToken = default)
    {
        Count(typeof(T));
        return _inner.DeserializeAsync<T>(bytes, cancellationToken);
    }

    public object? Deserialize(Type type, ReadOnlyMemory<byte> bytes)
    {
        Count(type);
        return _inner.Deserialize(type, bytes);
    }

    public ValueTask<object?> DeserializeAsync(
        Type type,
        ReadOnlyMemory<byte> bytes,
        CancellationToken cancellationToken = default)
    {
        Count(type);
        return _inner.DeserializeAsync(type, bytes, cancellationToken);
    }

    public void Dispose() => _inner.Dispose();

    private void Count(Type type)
    {
        if (type == typeof(BusRequest))
        {
            Interlocked.Increment(ref _requestReads);
        }
    }
}
