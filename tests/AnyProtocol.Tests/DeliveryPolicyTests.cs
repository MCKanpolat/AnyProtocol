using AnyProtocol.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Serializer.Abstraction.Exceptions;
using AnyProtocol.Storage.Abstraction;
using Xunit;

namespace AnyProtocol.Tests;

public sealed class DeliveryPolicyTests
{
    [Fact]
    public void Failures_that_cannot_succeed_again_are_permanent()
    {
        Assert.False(DeliveryFailureClassifier.IsTransient(new SerializationFailedException("bad body")));
        Assert.False(DeliveryFailureClassifier.IsTransient(
            new AnyProtocolValidationException(new FaultMessage("validation_failed", "invalid"))));
        Assert.False(DeliveryFailureClassifier.IsTransient(
            new AnyProtocolFaultException(new FaultMessage("rejected", "no"))));
        Assert.False(DeliveryFailureClassifier.IsTransient(
            new LargePayloadException(LargePayloadFailureCodes.IntegrityFailed, "corrupt")));
    }

    [Fact]
    public void Other_failures_are_worth_another_attempt()
    {
        Assert.True(DeliveryFailureClassifier.IsTransient(new IOException()));
        Assert.True(DeliveryFailureClassifier.IsTransient(new InvalidOperationException()));
        Assert.True(DeliveryFailureClassifier.IsTransient(new OperationCanceledException()));
        Assert.True(DeliveryFailureClassifier.IsTransient(
            new AnyProtocolFaultException(new FaultMessage("busy", "later", Retryable: true))));
        Assert.True(DeliveryFailureClassifier.IsTransient(
            new LargePayloadException(LargePayloadFailureCodes.NotFound, "not yet", retryable: true)));
    }

    [Fact]
    public void Builders_reject_an_unusable_policy()
    {
        var events = new EventOptionsBuilder("events");
        var server = new ServerOptionsBuilder();

        Assert.Throws<ArgumentOutOfRangeException>(
            () => events.WithDelivery(new DeliveryPolicy { MaxAttempts = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => events.WithDelivery(new DeliveryPolicy { InitialDelay = TimeSpan.FromSeconds(-1) }));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => server.WithDelivery(new DeliveryPolicy { MaxDelay = TimeSpan.Zero }));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => server.WithDelivery(new DeliveryPolicy { JitterFactor = 2 }));
        Assert.Throws<ArgumentNullException>(
            () => server.WithDelivery(new DeliveryPolicy { ShouldRetry = null! }));
    }
}
