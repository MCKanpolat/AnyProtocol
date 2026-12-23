using System.Collections.Concurrent;
using AnyProtocol.Abstraction;
using AnyProtocol.DependencyInjection.Microsoft;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Serializer.TextJson;
using Microsoft.Extensions.DependencyInjection;

namespace AnyProtocol.LoadTests;

[Channel("performance-bus")]
public interface ILoadService
{
    ValueTask<LoadReply> EchoAsync(LoadRequest request, CancellationToken cancellationToken);
}

public sealed record LoadRequest(byte[] Data);

public sealed record LoadReply(byte[] Data);

public sealed class LoadEvent
{
    public string Id { get; set; } = string.Empty;

    public byte[] Data { get; set; } = [];
}

public sealed class LoadService : ILoadService
{
    public ValueTask<LoadReply> EchoAsync(LoadRequest request, CancellationToken cancellationToken)
        => new(new LoadReply(request.Data));
}

/// <summary>The events that were published and have not reached their handler yet.</summary>
public sealed class LoadCompletions
{
    public ConcurrentDictionary<string, TaskCompletionSource> Pending { get; } = new();
}

public sealed class LoadEventHandler(LoadCompletions completions) : IEventConsumer<LoadEvent>
{
    public ValueTask ConsumeAsync(LoadEvent @event, EventContext context, CancellationToken cancellationToken)
    {
        if (completions.Pending.TryRemove(@event.Id, out var completion))
        {
            completion.TrySetResult();
        }

        return ValueTask.CompletedTask;
    }
}

/// <summary>
/// Measures what an application sees: the same transports behind <c>AddAnyProtocol</c>, with its
/// serializer, pipeline, delivery policy, and concurrency settings.
/// </summary>
internal sealed class BusWorkload : ILoadWorkload
{
    public const string ScenarioPrefix = "bus-";

    private readonly ServiceProvider _provider;
    private readonly IAnyProtocolBus _bus;
    private readonly byte[] _payload;
    private readonly TimeSpan _timeout;
    private readonly bool _requestReply;

    private BusWorkload(ServiceProvider provider, LoadTestOptions options)
    {
        _provider = provider;
        _bus = provider.GetRequiredService<IAnyProtocolBus>();
        _payload = LoadScenarioRunner.CreatePayload(options.PayloadBytes);
        _timeout = options.OperationTimeout;
        _requestReply = options.Scenario == "bus-request-reply";
    }

    public static async Task<ILoadWorkload> CreateAsync(
        LoadTestOptions options,
        IMessagingProtocol transport,
        CancellationToken cancellationToken)
    {
        var services = new ServiceCollection();
        services.AddSingleton<LoadCompletions>();
        services.AddAnyProtocol(link =>
        {
            link.UseSerializer(new TextJsonMessageSerializer());
            link.AddTransport("load", transport);
            if (options.Scenario == "bus-request-reply")
            {
                link.AddServer<ILoadService, LoadService>(
                    server => server.UseTransport("load").WithConcurrency(options.Concurrency));
                link.AddClient<ILoadService>(
                    client => client.UseTransport("load").WithTimeout(options.OperationTimeout));
            }
            else
            {
                link.AddEventHandler<LoadEvent, LoadEventHandler>(
                    handler => handler.UseTransport("load").WithConcurrency(options.Concurrency));
            }
        });
        var workload = new BusWorkload(services.BuildServiceProvider(), options);
        try
        {
            await workload._bus.StartAsync(cancellationToken);
            return workload;
        }
        catch
        {
            await workload.DisposeAsync();
            throw;
        }
    }

    public async Task ExecuteAsync(CancellationToken cancellationToken)
    {
        if (_requestReply)
        {
            var reply = await _provider.GetRequiredService<ILoadService>()
                .EchoAsync(new LoadRequest(_payload), cancellationToken);
            if (!reply.Data.AsSpan().SequenceEqual(_payload))
            {
                throw new InvalidDataException("Request/reply payload was corrupted.");
            }

            return;
        }

        var pending = _provider.GetRequiredService<LoadCompletions>().Pending;
        var id = Guid.NewGuid().ToString("N");
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pending[id] = completion;
        using var operationTimeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        operationTimeout.CancelAfter(_timeout);
        try
        {
            await _provider.GetRequiredService<IEventPublisher<LoadEvent>>()
                .PublishAsync(new LoadEvent { Id = id, Data = _payload }, operationTimeout.Token);
            await completion.Task.WaitAsync(operationTimeout.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"A published event did not arrive within {_timeout}.");
        }
        finally
        {
            pending.TryRemove(id, out _);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _bus.StopAsync();
        await _provider.DisposeAsync();
    }
}
