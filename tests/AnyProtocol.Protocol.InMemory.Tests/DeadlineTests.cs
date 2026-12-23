using AnyProtocol.Abstraction;
using AnyProtocol.Conformance;
using AnyProtocol.Protocol.Abstraction;
using AnyProtocol.Serializer.TextJson;
using Xunit;

namespace AnyProtocol.Protocol.InMemory.Tests;

public sealed class DeadlineTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task One_way_message_past_its_deadline_is_still_processed()
    {
        var transport = new InMemoryMessagingProtocol();
        await using var host = await BusHost.StartAsync(
            transport,
            link => link.AddEventHandler<BusEvent, BusEventHandler>(
                options => options.UseTransport("bus")));
        var headers = new MessageHeaders
        {
            [HeaderNames.MessageId] = "late",
            [HeaderNames.MessageType] = nameof(MessageType.Event),
            [HeaderNames.Contract] = typeof(BusEvent).FullName,
            [HeaderNames.Deadline] = DateTimeOffset.UtcNow.AddHours(-1).ToString("O")
        };
        var body = await new TextJsonMessageSerializer().SerializeAsync(new BusEvent { Id = "late" });

        await transport.SendAsync("anyprotocol.event.bus-event", new TransportEnvelope(headers, body));

        await EventuallyAsync(() => host.Probe.Handled.Contains("late"));
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData(120, true)]
    public async Task Deadline_tolerance_covers_clock_differences(int? toleranceSeconds, bool executed)
    {
        var transport = new InMemoryMessagingProtocol();
        await using var host = await BusHost.StartAsync(
            transport,
            link =>
            {
                link.AddServer<IBusService, BusService>(options => options.UseTransport("bus"));
                if (toleranceSeconds is { } seconds)
                {
                    link.UseDeadlineTolerance(TimeSpan.FromSeconds(seconds));
                }
            });
        var method = new ContractDescriptorFactory()
            .CreateRuntimeCompatible(typeof(IBusService))
            .Methods.Single(candidate => candidate.MethodName == nameof(IBusService.EchoAsync));
        var reply = new TaskCompletionSource<TransportEnvelope>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        await using var replies = await transport.SubscribeAsync(
            "replies",
            (envelope, _) =>
            {
                reply.TrySetResult(envelope);
                return ValueTask.CompletedTask;
            });
        var headers = new MessageHeaders
        {
            [HeaderNames.MessageId] = "skewed",
            [HeaderNames.MessageType] = nameof(MessageType.Request),
            [HeaderNames.Contract] = method.ContractName,
            [HeaderNames.Method] = method.MethodName,
            [HeaderNames.ReplyTo] = "replies",
            [HeaderNames.Deadline] = DateTimeOffset.UtcNow.AddMinutes(-1).ToString("O")
        };
        var body = await new TextJsonMessageSerializer().SerializeAsync(new BusRequest("skewed"));

        await transport.SendAsync(method.Channel, new TransportEnvelope(headers, body));
        var response = await reply.Task.WaitAsync(Timeout);

        Assert.Equal(executed ? 1 : 0, host.Probe.RequestsFor("skewed"));
        Assert.Equal(
            executed ? MessageType.Response : MessageType.Fault,
            response.Headers.Get(HeaderNames.MessageType, MessageType.Event));
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        var started = System.Diagnostics.Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(started.Elapsed < Timeout, "The condition was not met in time.");
            await Task.Delay(20);
        }
    }
}
