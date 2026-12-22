using AnyProtocol.Storage.Abstraction;
using Xunit;

namespace AnyProtocol.Storage.Redis.Tests;

public sealed class RedisMessageDeduplicationStoreTests(RedisFixture fixture)
    : IClassFixture<RedisFixture>
{
    [SkippableFact]
    public async Task Redis_inbox_claims_complete_and_release_atomically()
    {
        fixture.RequireRedis();
        await using var store = CreateStore();

        var results = await Task.WhenAll(
            Enumerable.Range(0, 32)
                .Select(
                    _ => store.TryAcquireAsync("message-1", TimeSpan.FromSeconds(30))
                        .AsTask()));
        var owner = Assert.Single(
            results,
            static result => result.Status == DeduplicationStatus.Acquired).Lease!.Value;

        var waiting = await store.TryAcquireAsync("message-1", TimeSpan.FromSeconds(30));
        Assert.Equal(DeduplicationStatus.InProgress, waiting.Status);
        Assert.InRange(waiting.RetryAfter!.Value, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30));
        Assert.True(await store.RenewAsync(owner, TimeSpan.FromMinutes(2)));
        var renewed = await store.TryAcquireAsync("message-1", TimeSpan.FromSeconds(30));
        Assert.True(renewed.RetryAfter > TimeSpan.FromMinutes(1));

        await store.CompleteAsync(owner, TimeSpan.FromMinutes(1));
        Assert.False(await store.RenewAsync(owner, TimeSpan.FromMinutes(2)));
        var completed = await store.TryAcquireAsync("message-1", TimeSpan.FromSeconds(30));
        Assert.Equal(DeduplicationStatus.Completed, completed.Status);

        var retry = await store.TryAcquireAsync("message-2", TimeSpan.FromSeconds(30));
        await store.ReleaseAsync(retry.Lease!.Value);
        var again = await store.TryAcquireAsync("message-2", TimeSpan.FromSeconds(30));
        Assert.Equal(DeduplicationStatus.Acquired, again.Status);
    }

    private RedisMessageDeduplicationStore CreateStore()
        => new(
            "inbox",
            new RedisMessageDeduplicationOptions
            {
                ConnectionString = fixture.ConnectionString,
                KeyPrefix = $"anyprotocol:inbox-test:{Guid.NewGuid():N}"
            });
}
