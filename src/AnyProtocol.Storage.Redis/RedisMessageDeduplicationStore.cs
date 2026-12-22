using System.Security.Cryptography;
using System.Text;
using AnyProtocol.Storage.Abstraction;
using StackExchange.Redis;

namespace AnyProtocol.Storage.Redis;

/// <summary>Coordinates durable inbox claims through atomic Redis operations.</summary>
public sealed class RedisMessageDeduplicationStore : IMessageDeduplicationStore, IAsyncDisposable
{
    // Returns {status, remaining milliseconds}; the statuses follow DeduplicationStatus.
    private const string AcquireScript = """
        local current = redis.call('GET', KEYS[1])
        if not current then
            redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
            return {0, 0}
        end
        if current == 'completed' then
            return {2, 0}
        end
        return {1, redis.call('PTTL', KEYS[1])}
        """;

    private const string RenewScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('PEXPIRE', KEYS[1], ARGV[2])
        end
        return 0
        """;

    private const string CompleteScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            redis.call('PSETEX', KEYS[1], ARGV[2], 'completed')
            return 1
        end
        return 0
        """;

    private const string ReleaseScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        end
        return 0
        """;

    private readonly RedisMessageDeduplicationOptions _options;
    private readonly Lazy<Task<ConnectionMultiplexer>> _connection;

    /// <summary>Creates a Redis inbox store without opening a connection.</summary>
    public RedisMessageDeduplicationStore(
        string name,
        RedisMessageDeduplicationOptions options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ConnectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.KeyPrefix);
        Name = name;
        _options = options;
        _connection = new Lazy<Task<ConnectionMultiplexer>>(
            () => ConnectionMultiplexer.ConnectAsync(_options.ConnectionString!),
            LazyThreadSafetyMode.ExecutionAndPublication);
    }

    /// <inheritdoc />
    public string Name { get; }

    /// <inheritdoc />
    public async ValueTask<DeduplicationResult> TryAcquireAsync(
        string key,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration));
        }

        var lease = new MessageDeduplicationLease(
            key,
            Convert.ToHexString(RandomNumberGenerator.GetBytes(16)).ToLowerInvariant());
        var database = await GetDatabaseAsync(cancellationToken).ConfigureAwait(false);
        var reply = (RedisResult[])(await database.ScriptEvaluateAsync(
                AcquireScript,
                [CreateKey(key)],
                [lease.Token, ToMilliseconds(leaseDuration)])
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false))!;
        return (DeduplicationStatus)(int)reply[0] switch
        {
            DeduplicationStatus.Acquired => new DeduplicationResult(DeduplicationStatus.Acquired, lease),
            DeduplicationStatus.InProgress => new DeduplicationResult(
                DeduplicationStatus.InProgress,
                RetryAfter: TimeSpan.FromMilliseconds(Math.Max((long)reply[1], 0))),
            _ => new DeduplicationResult(DeduplicationStatus.Completed)
        };
    }

    /// <inheritdoc />
    public async ValueTask<bool> RenewAsync(
        MessageDeduplicationLease lease,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration));
        }

        var database = await GetDatabaseAsync(cancellationToken).ConfigureAwait(false);
        var result = await database.ScriptEvaluateAsync(
                RenewScript,
                [CreateKey(lease.Key)],
                [lease.Token, ToMilliseconds(leaseDuration)])
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        return (long)result == 1;
    }

    /// <inheritdoc />
    public async ValueTask CompleteAsync(
        MessageDeduplicationLease lease,
        TimeSpan retention,
        CancellationToken cancellationToken = default)
    {
        if (retention <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(retention));
        }

        var database = await GetDatabaseAsync(cancellationToken).ConfigureAwait(false);
        var result = await database.ScriptEvaluateAsync(
                CompleteScript,
                [CreateKey(lease.Key)],
                [lease.Token, ToMilliseconds(retention)])
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        if ((long)result != 1)
        {
            throw new InvalidOperationException(
                $"The inbox lease '{lease.Key}' is no longer owned.");
        }
    }

    /// <inheritdoc />
    public async ValueTask ReleaseAsync(
        MessageDeduplicationLease lease,
        CancellationToken cancellationToken = default)
    {
        var database = await GetDatabaseAsync(cancellationToken).ConfigureAwait(false);
        _ = await database.ScriptEvaluateAsync(
                ReleaseScript,
                [CreateKey(lease.Key)],
                [lease.Token])
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (!_connection.IsValueCreated)
        {
            return;
        }

        var connection = await _connection.Value.ConfigureAwait(false);
        await connection.DisposeAsync().ConfigureAwait(false);
    }

    private async ValueTask<IDatabase> GetDatabaseAsync(CancellationToken cancellationToken)
    {
        var connection = await _connection.Value.WaitAsync(cancellationToken).ConfigureAwait(false);
        return connection.GetDatabase();
    }

    private static long ToMilliseconds(TimeSpan duration)
        => checked((long)Math.Ceiling(duration.TotalMilliseconds));

    private RedisKey CreateKey(string key)
    {
        var idHash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(key)))
            .ToLowerInvariant();
        return $"{_options.KeyPrefix}:{idHash}";
    }
}
