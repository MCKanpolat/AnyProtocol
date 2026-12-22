using AnyProtocol.Abstraction;
using AnyProtocol.Authorization.Abstraction;
using AnyProtocol.DependencyInjection.Abstraction;
using AnyProtocol.DependencyInjection.Microsoft;
using AnyProtocol.Protocol.InMemory;
using AnyProtocol.Serializer.TextJson;
using AnyProtocol.Storage.Abstraction;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace AnyProtocol.Tests;

public sealed class ArchitecturalGapTests
{
    [Fact]
    public async Task Protected_routes_fail_startup_without_authorization_filter()
    {
        await using var provider = CreateProtectedProvider(addFilter: false, addProvider: true);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => GetAuthorizationValidator(provider).StartAsync(CancellationToken.None));

        Assert.Contains(nameof(AuthorizationFilter), exception.Message);
        Assert.Contains(nameof(IProtectedService.ReadAsync), exception.Message);
    }

    [Fact]
    public async Task Protected_routes_fail_startup_without_authorization_provider()
    {
        await using var provider = CreateProtectedProvider(addFilter: true, addProvider: false);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => GetAuthorizationValidator(provider).StartAsync(CancellationToken.None));

        Assert.Contains(nameof(IAuthorizationProvider), exception.Message);
        Assert.Contains(nameof(IProtectedService.ReadAsync), exception.Message);
    }

    [Fact]
    public async Task Protected_routes_accept_complete_authorization_configuration()
    {
        await using var provider = CreateProtectedProvider(addFilter: true, addProvider: true);

        await GetAuthorizationValidator(provider).StartAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Inbox_filter_fails_startup_when_named_store_is_missing()
    {
        var services = new ServiceCollection();
        services.AddAnyProtocol(link => link
            .UseSerializer(new TextJsonMessageSerializer())
            .AddTransport("memory", new InMemoryMessagingProtocol())
            .AddServerFilter(new InboxDeduplicationFilter(
                new InboxDeduplicationOptions { StoreName = "missing" })));
        await using var provider = services.BuildServiceProvider();
        var validator = provider.GetServices<IHostedService>().Single(
            static service => service.GetType().Name == "InboxConfigurationValidationService");

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => validator.StartAsync(CancellationToken.None));

        Assert.Contains("missing", exception.Message);
        Assert.Contains(nameof(IMessageDeduplicationStore), exception.Message);
    }

    [Fact]
    public async Task Inbox_filter_suppresses_a_completed_duplicate()
    {
        var store = new InMemoryMessageDeduplicationStore();
        var filter = CreateInboxFilter();
        var resolver = new TestResolver(store);
        var invocations = 0;

        var first = CreateEventContext("message-1", resolver);
        await filter.InvokeAsync(first, _ =>
        {
            invocations++;
            return ValueTask.CompletedTask;
        });

        var duplicate = CreateEventContext("message-1", resolver);
        await filter.InvokeAsync(duplicate, _ =>
        {
            invocations++;
            return ValueTask.CompletedTask;
        });

        Assert.Equal(1, invocations);
        Assert.Equal(true, duplicate.Items[InboxDeduplicationFilter.DuplicateItemKey]);
    }

    [Fact]
    public async Task Inbox_filter_releases_failed_work_for_redelivery()
    {
        var store = new InMemoryMessageDeduplicationStore();
        var filter = CreateInboxFilter();
        var resolver = new TestResolver(store);
        var invocations = 0;

        await Assert.ThrowsAsync<IOException>(
            () => filter.InvokeAsync(
                    CreateEventContext("message-1", resolver),
                    _ =>
                    {
                        invocations++;
                        return ValueTask.FromException(new IOException("failed"));
                    })
                .AsTask());
        await filter.InvokeAsync(
            CreateEventContext("message-1", resolver),
            _ =>
            {
                invocations++;
                return ValueTask.CompletedTask;
            });

        Assert.Equal(2, invocations);
    }

    [Fact]
    public async Task Inbox_store_allows_only_one_concurrent_owner()
    {
        var store = new InMemoryMessageDeduplicationStore();

        var leases = await Task.WhenAll(
            Enumerable.Range(0, 64)
                .Select(
                    _ => store.TryAcquireAsync("message-1", TimeSpan.FromMinutes(1))
                        .AsTask()));

        Assert.Single(leases, static result => result.Status == DeduplicationStatus.Acquired);
        Assert.All(
            leases.Where(static result => result.Status != DeduplicationStatus.Acquired),
            static result => Assert.Equal(DeduplicationStatus.InProgress, result.Status));
    }

    [Fact]
    public async Task Inbox_filter_keeps_the_lease_of_a_handler_that_outlives_it()
    {
        var store = new InMemoryMessageDeduplicationStore();
        var filter = CreateInboxFilter(TimeSpan.FromMilliseconds(300));
        var resolver = new TestResolver(store);
        var invocations = 0;
        ValueTask Handle(IMessageContext context)
        {
            Interlocked.Increment(ref invocations);
            return new ValueTask(Task.Delay(TimeSpan.FromSeconds(1)));
        }

        var first = filter.InvokeAsync(CreateEventContext("message-1", resolver), Handle).AsTask();
        await Task.Delay(TimeSpan.FromMilliseconds(600));
        var duplicate = CreateEventContext("message-1", resolver);
        await filter.InvokeAsync(duplicate, Handle);
        await first;

        Assert.Equal(1, invocations);
        Assert.Equal(true, duplicate.Items[InboxDeduplicationFilter.DuplicateItemKey]);
    }

    [Fact]
    public async Task Inbox_filter_acknowledges_a_handled_message_the_store_cannot_complete()
    {
        var store = new UncompletableStore(new InMemoryMessageDeduplicationStore());
        var invocations = 0;

        await CreateInboxFilter().InvokeAsync(
            CreateEventContext("message-1", new TestResolver(store)),
            _ =>
            {
                invocations++;
                return ValueTask.CompletedTask;
            });

        Assert.Equal(1, invocations);
        Assert.Equal(3, store.CompletionAttempts);
        Assert.Equal(0, store.Releases);
    }

    [Fact]
    public async Task Inbox_filter_keeps_consumers_of_one_message_apart()
    {
        var store = new InMemoryMessageDeduplicationStore();
        var filter = CreateInboxFilter();
        var resolver = new TestResolver(store);
        var invocations = 0;
        ValueTask Handle(IMessageContext context)
        {
            invocations++;
            return ValueTask.CompletedTask;
        }

        await filter.InvokeAsync(CreateEventContext("message-1", resolver, "billing"), Handle);
        await filter.InvokeAsync(CreateEventContext("message-1", resolver, "shipping"), Handle);
        await filter.InvokeAsync(CreateEventContext("message-1", resolver, "billing"), Handle);

        Assert.Equal(2, invocations);
    }

    private static ServiceProvider CreateProtectedProvider(bool addFilter, bool addProvider)
    {
        var services = new ServiceCollection();
        if (addProvider)
        {
            services.AddSingleton<IAuthorizationProvider, AllowAuthorizationProvider>();
        }

        services.AddAnyProtocol(
            link =>
            {
                link.UseSerializer(new TextJsonMessageSerializer())
                    .AddTransport("memory", new InMemoryMessagingProtocol())
                    .AddServer<IProtectedService, ProtectedService>(
                        server => server.UseTransport("memory"));
                if (addFilter)
                {
                    link.AddServerFilter(new AuthorizationFilter());
                }
            });
        return services.BuildServiceProvider();
    }

    private static IHostedService GetAuthorizationValidator(IServiceProvider provider)
        => provider.GetServices<IHostedService>().Single(
            static service => service.GetType().Name ==
                              "AuthorizationConfigurationValidationService");

    private static InboxDeduplicationFilter CreateInboxFilter(TimeSpan? leaseDuration = null)
        => new(
            new InboxDeduplicationOptions
            {
                StoreName = "in-memory",
                LeaseDuration = leaseDuration ?? TimeSpan.FromMinutes(1),
                Retention = TimeSpan.FromHours(1)
            });

    private static MessageContext CreateEventContext(
        string messageId,
        IDependencyResolver resolver,
        string channel = "events")
    {
        var context = new MessageContext(
            new MessageHeaders { [HeaderNames.MessageId] = messageId },
            ReadOnlyMemory<byte>.Empty,
            channel,
            MessageType.Event,
            MessageDirection.Inbound);
        context.Invocation = new MessageInvocation(CancellationToken.None, resolver);
        return context;
    }

    [RequirePermission("orders.read")]
    public interface IProtectedService
    {
        Task ReadAsync();
    }

    public sealed class ProtectedService : IProtectedService
    {
        public Task ReadAsync() => Task.CompletedTask;
    }

    private sealed class AllowAuthorizationProvider : IAuthorizationProvider
    {
        public ValueTask<bool> CheckPermissionsAsync(
            IEnumerable<string> permissions,
            CancellationToken cancellationToken = default)
            => ValueTask.FromResult(true);
    }

    private sealed class UncompletableStore(IMessageDeduplicationStore inner) : IMessageDeduplicationStore
    {
        public int CompletionAttempts { get; private set; }

        public int Releases { get; private set; }

        public string Name => inner.Name;

        public ValueTask<DeduplicationResult> TryAcquireAsync(
            string key,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
            => inner.TryAcquireAsync(key, leaseDuration, cancellationToken);

        public ValueTask<bool> RenewAsync(
            MessageDeduplicationLease lease,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
            => inner.RenewAsync(lease, leaseDuration, cancellationToken);

        public ValueTask CompleteAsync(
            MessageDeduplicationLease lease,
            TimeSpan retention,
            CancellationToken cancellationToken = default)
        {
            CompletionAttempts++;
            return ValueTask.FromException(new IOException("store unavailable"));
        }

        public ValueTask ReleaseAsync(
            MessageDeduplicationLease lease,
            CancellationToken cancellationToken = default)
        {
            Releases++;
            return inner.ReleaseAsync(lease, cancellationToken);
        }
    }

    private sealed class TestResolver(params object[] services) : IDependencyResolver
    {
        public TService? Resolve<TService>() where TService : class
            => services.OfType<TService>().SingleOrDefault();

        public object? Resolve(Type serviceType)
            => services.SingleOrDefault(serviceType.IsInstanceOfType);

        public IEnumerable<TService> ResolveAll<TService>() where TService : class
            => services.OfType<TService>();

        public IEnumerable<object?> ResolveAll(Type serviceType)
            => services.Where(serviceType.IsInstanceOfType);
    }
}
