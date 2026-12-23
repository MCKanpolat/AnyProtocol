using AnyProtocol.Abstraction;
using AnyProtocol.Conformance;
using Xunit;

namespace AnyProtocol.Protocol.InMemory.Tests;

public sealed class DrainTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task In_flight_handler_can_call_another_service_during_drain()
    {
        var transport = new InMemoryMessagingProtocol();
        await using var caller = await BusHost.StartAsync(
            transport,
            link =>
            {
                link.AddClient<IBusService>(options => options.UseTransport("bus").WithTimeout(Timeout));
                link.AddServer<IFirstSharedService, SharedChannelService>(
                    options => options.UseTransport("bus"));
            });
        await using var draining = await BusHost.StartAsync(
            transport,
            link =>
            {
                link.AddServer<IBusService, BusService>(options => options.UseTransport("bus"));
                link.AddClient<IFirstSharedService>(
                    options => options.UseTransport("bus").WithTimeout(Timeout));
            });
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nested = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        draining.Probe.OnRequest = async (_, cancellationToken) =>
        {
            entered.TrySetResult();
            await release.Task;
            try
            {
                // The first call of this client: its reply subscription opens during the drain.
                var reply = await draining.Get<IFirstSharedService>()
                    .PingAsync(new BusRequest("nested"), cancellationToken);
                nested.TrySetResult(reply.Id);
            }
            catch (Exception exception)
            {
                nested.TrySetException(exception);
            }
        };

        var call = caller.Get<IBusService>().EchoAsync(new BusRequest("outer"), default).AsTask();
        await entered.Task.WaitAsync(Timeout);
        var stop = draining.StopAsync().AsTask();
        release.TrySetResult();

        Assert.Equal("nested", await nested.Task.WaitAsync(Timeout));
        Assert.Equal("outer", (await call.WaitAsync(Timeout)).Id);
        await stop.WaitAsync(Timeout);
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => draining.Get<IFirstSharedService>()
                .PingAsync(new BusRequest("after"), default)
                .AsTask());
    }

    [Fact]
    public async Task Stop_waits_for_an_outbound_operation_in_flight()
    {
        var gate = new BlockingFilter();
        await using var host = await BusHost.StartAsync(
            new InMemoryMessagingProtocol(),
            link =>
            {
                link.AddEventHandler<BusEvent, BusEventHandler>(options => options.UseTransport("bus"));
                link.AddClientFilter(gate);
            });
        var publish = host.Get<IEventPublisher<BusEvent>>()
            .PublishAsync(new BusEvent { Id = "leaving" })
            .AsTask();
        await gate.Entered.Task.WaitAsync(Timeout);

        var stop = host.StopAsync().AsTask();
        await Task.Delay(200);
        Assert.False(stop.IsCompleted);
        gate.Release.TrySetResult();

        await publish.WaitAsync(Timeout);
        await stop.WaitAsync(Timeout);
    }

    private sealed class BlockingFilter : IMessageFilter
    {
        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask InvokeAsync(IMessageContext context, MessageFilterDelegate next)
        {
            Entered.TrySetResult();
            await Release.Task;
            await next(context);
        }
    }
}
