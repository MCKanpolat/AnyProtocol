# Transport development

AnyProtocol transport contracts are capability-oriented. `IMessagingProtocol`
contains only shared lifecycle and capability metadata; an implementation opts
into each operation it actually supports.

## API boundary classification

- Application API: `LinkBuilder`, contract attributes, client/event abstractions, fault and
  validation types, message metadata/schema contracts, payload policy options, and
  `ILargePayloadStore`.
- Provider SPI: `IMessagingProtocol`, operation capability interfaces, `TransportEnvelope`,
  `TransportSemantics`, codecs, and subscription contracts.
- Hosting SPI: `RuntimePlan`, `MessageDispatcher`, `TransportRegistry`,
  `OutboundOperationExecutor`, and `OutboundOperationLifetime`. ASP.NET Core, MCP, and Microsoft DI
  adapters compose these types; application code normally does not.
- Implementation detail: dispatch path components, route tables, subscription ownership, and
  `RuntimeLifetimeOwner` remain internal. Cross-assembly framework access uses explicit friend
  assemblies instead of public visibility.

## Choose the smallest contracts

- `ISendTransport` — publish an envelope to a logical channel.
- `ISubscriptionTransport` — consume envelopes from a logical channel.
- `IRequestReplyTransport` — perform native request/reply.
- `IStreamingTransport` — perform native streaming.
- `INativeServerTransport` — the host owns server dispatch, so the transport
  does not expose send or subscription operations.

Most broker transports implement both `ISendTransport` and
`ISubscriptionTransport`. A request-only HTTP client can implement
`ISendTransport` and `IRequestReplyTransport`; it does not need to implement
`ISubscriptionTransport`. A native server adapter can implement only
`IMessagingProtocol`, `INativeServerTransport`, and any readiness contract it
supports.

```csharp
public sealed class ExampleRequestTransport :
    ISendTransport,
    IRequestReplyTransport
{
    public TransportCapabilities Capabilities => TransportCapabilities.NativeHeaders;

    public TransportSemantics Semantics { get; } = new()
    {
        DeliveryGuarantee = TransportDeliveryGuarantee.AtMostOnce,
        Ordering = TransportOrdering.None,
        Durability = TransportDurability.Volatile,
        SupportsCancellation = true
    };

    public ValueTask SendAsync(
        string channel,
        TransportEnvelope envelope,
        CancellationToken cancellationToken = default)
        => throw new NotSupportedException("Example omitted.");

    public ValueTask<TransportEnvelope> RequestAsync(
        string channel,
        TransportEnvelope request,
        CancellationToken cancellationToken = default)
        => throw new NotSupportedException("Example omitted.");

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
```

Capability interfaces are the source of truth for callable operations. The link
validator derives native request/reply and streaming support from
`IRequestReplyTransport` and `IStreamingTransport`. `TransportCapabilities`
remains for wire and broker properties that are not represented by an operation
interface. For emulated request/reply or streaming, the transport must expose
both send and subscription contracts. Missing contracts fail during
`LinkBuilder.Build`, before the bus starts.

Implement `ITransportRuntimeAware` to log. Applications construct transports before the container
exists, so the bus passes `TransportRuntimeContext.LogWriterFactory` to `Attach` before the first
subscription. `Attach` can be called more than once. Never let a failed delivery or a stopped
consumer go unreported.

`ISubscriptionTransport.SubscribeAsync` returns an `ITransportSubscription`.
Implement `StopAcceptingAsync` as the transport-specific quiesce operation and
keep it separate from `DisposeAsync`: the bus uses the former during the
`Draining` phase and the latter only after the bounded drain/forced-cancellation
window. Document whether quiescing preserves, requeues, or cancels an in-flight
callback. New callbacks must not be admitted after quiesce begins.
If a callback races with the shared admission gate and throws
`MessageAdmissionRejectedException`, durable transports must requeue or leave the
delivery uncommitted; it is a shutdown signal, not a handler fault or dead-letter case.

The handler contract is the whole failure protocol: return means acknowledge, throw means do not.
A transport never retries, classifies, or dead-letters on its own, because the bus already did
before the exception reached it. Redeliver after a short growing delay. A durable transport that
supports dead-lettering implements `IDeadLetterTransport`; when it cannot write there, it throws
`DeadLetterUnavailableException`, and a delivery that receives it must stop consuming and report
`NotReady` through `ITransportReadiness`.

## Invariants

A transport must keep these, whatever its broker does:

1. A message is acknowledged only when its handler returned.
2. A subscription that stops without being asked is visible in the log, in the metrics, and in readiness.
3. A failing or slow handler does not stop another subscription, another consumer group, or a shared
   socket or receive loop. Replies keep flowing while an inbound queue is full.
4. Quiescing stops inbound delivery first; sends keep working until the transport is disposed.
5. The application's correlation id is carried and never used to match a reply.
6. The transport neither retries nor dead-letters on its own.

## Bus conformance tests

`tests/AnyProtocol.Conformance` holds two suites. `TransportConformanceTests` drives the transport
alone. `BusConformanceTests` runs it behind `AddAnyProtocol`, where the delivery policy, dead-letter
writes, inbox, concurrency, deadlines, drain, and stream flow control meet the transport; most
failures of the invariants only show up there. Derive from both. For the bus suite, return a
`BusTopology` that creates the server and client transports and says what the transport supports
(`SeparateClientHost`, `SupportsIndependentServices`, `HasDeadLetter`); override `Timeout` and
`LongHandlerDuration` to fit the broker. A scenario the transport cannot express is skipped by the
suite itself, not by the derived class.
