using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Protocol.InMemory;
using AnyProtocol.Serializer.TextJson;
using Xunit;

namespace AnyProtocol.Tests;

public sealed class EventRegistrationTests
{
    [Fact]
    public void One_service_can_consume_an_event_in_several_groups()
    {
        var plan = Link()
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("first").ConsumerGroup("billing"))
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("first").ConsumerGroup("mail"))
            .Build();

        Assert.Equal(2, plan.EventRegistrations.Length);
        Assert.Equal("first", Assert.Single(plan.EventPublishers).Protocol.Value);
    }

    [Fact]
    public void The_same_group_cannot_register_an_event_twice()
    {
        var link = Link()
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("first").ConsumerGroup("mail"))
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("first").ConsumerGroup("mail"));

        var exception = Assert.Throws<InvalidOperationException>(() => link.Build());

        Assert.Contains("registered more than once", exception.Message);
    }

    [Fact]
    public void An_event_with_two_targets_needs_an_explicit_publisher()
    {
        var link = Link()
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("first"))
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("second"));

        var exception = Assert.Throws<InvalidOperationException>(() => link.Build());

        Assert.Contains("AddEventPublisher<Shipped>", exception.Message);
    }

    [Fact]
    public void The_explicit_publisher_decides_the_target()
    {
        var plan = Link()
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("first"))
            .AddEventHandler<Shipped, ShippedHandler>(options => options.UseTransport("second"))
            .AddEventPublisher<Shipped>(options => options.UseTransport("second"))
            .Build();

        Assert.Equal("second", Assert.Single(plan.EventPublishers).Protocol.Value);
    }

    [Fact]
    public void An_event_has_only_one_explicit_publisher()
    {
        var link = Link()
            .AddEventPublisher<Shipped>(options => options.UseTransport("first"))
            .AddEventPublisher<Shipped>(options => options.UseTransport("second"));

        Assert.Throws<InvalidOperationException>(() => link.Build());
    }

    private static LinkBuilder Link()
        => new LinkBuilder()
            .UseSerializer(new TextJsonMessageSerializer())
            .AddTransport("first", new InMemoryMessagingProtocol())
            .AddTransport("second", new InMemoryMessagingProtocol());

    public sealed record Shipped(string Id);

    public sealed class ShippedHandler : IEventConsumer<Shipped>
    {
        public ValueTask ConsumeAsync(Shipped e, EventContext context, CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }
}
