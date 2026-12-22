using System.Collections.Concurrent;
using System.Security.Cryptography;
using AnyProtocol.Storage.Abstraction;

namespace AnyProtocol;

/// <summary>Provides a process-local inbox store for tests and single-instance applications.</summary>
public sealed class InMemoryMessageDeduplicationStore : IMessageDeduplicationStore
{
    private readonly ConcurrentDictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;

    /// <summary>Creates a process-local inbox store.</summary>
    public InMemoryMessageDeduplicationStore(
        string name = "in-memory",
        TimeProvider? timeProvider = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public string Name { get; }

    /// <inheritdoc />
    public ValueTask<DeduplicationResult> TryAcquireAsync(
        string key,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration));
        }

        cancellationToken.ThrowIfCancellationRequested();
        while (true)
        {
            var now = _timeProvider.GetUtcNow();
            if (_entries.TryGetValue(key, out var current))
            {
                if (current.ExpiresAt > now)
                {
                    return ValueTask.FromResult(
                        current.Completed
                            ? new DeduplicationResult(DeduplicationStatus.Completed)
                            : new DeduplicationResult(
                                DeduplicationStatus.InProgress,
                                RetryAfter: current.ExpiresAt - now));
                }

                _ = ((ICollection<KeyValuePair<string, Entry>>)_entries).Remove(
                    new KeyValuePair<string, Entry>(key, current));
                continue;
            }

            var lease = new MessageDeduplicationLease(
                key,
                Convert.ToHexString(RandomNumberGenerator.GetBytes(16)).ToLowerInvariant());
            if (_entries.TryAdd(
                    key,
                    new Entry(lease.Token, now.Add(leaseDuration), Completed: false)))
            {
                return ValueTask.FromResult(new DeduplicationResult(DeduplicationStatus.Acquired, lease));
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> RenewAsync(
        MessageDeduplicationLease lease,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration));
        }

        cancellationToken.ThrowIfCancellationRequested();
        while (_entries.TryGetValue(lease.Key, out var current))
        {
            var now = _timeProvider.GetUtcNow();
            if (current.Completed ||
                current.ExpiresAt <= now ||
                !string.Equals(current.Token, lease.Token, StringComparison.Ordinal))
            {
                break;
            }

            if (_entries.TryUpdate(lease.Key, current with { ExpiresAt = now.Add(leaseDuration) }, current))
            {
                return ValueTask.FromResult(true);
            }
        }

        return ValueTask.FromResult(false);
    }

    /// <inheritdoc />
    public ValueTask CompleteAsync(
        MessageDeduplicationLease lease,
        TimeSpan retention,
        CancellationToken cancellationToken = default)
    {
        if (retention <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(retention));
        }

        cancellationToken.ThrowIfCancellationRequested();
        while (_entries.TryGetValue(lease.Key, out var current))
        {
            if (!string.Equals(current.Token, lease.Token, StringComparison.Ordinal) ||
                current.ExpiresAt <= _timeProvider.GetUtcNow())
            {
                break;
            }

            var completed = current with
            {
                ExpiresAt = _timeProvider.GetUtcNow().Add(retention),
                Completed = true
            };
            if (_entries.TryUpdate(lease.Key, completed, current))
            {
                return ValueTask.CompletedTask;
            }
        }

        return ValueTask.FromException(
            new InvalidOperationException(
                $"The inbox lease '{lease.Key}' is no longer owned."));
    }

    /// <inheritdoc />
    public ValueTask ReleaseAsync(
        MessageDeduplicationLease lease,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_entries.TryGetValue(lease.Key, out var current) &&
            !current.Completed &&
            string.Equals(current.Token, lease.Token, StringComparison.Ordinal))
        {
            _ = ((ICollection<KeyValuePair<string, Entry>>)_entries).Remove(
                new KeyValuePair<string, Entry>(lease.Key, current));
        }

        return ValueTask.CompletedTask;
    }

    private sealed record Entry(string Token, DateTimeOffset ExpiresAt, bool Completed);
}
