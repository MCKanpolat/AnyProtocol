# ZeroMQ protocol

`AnyProtocol.Protocol.ZeroMq` provides brokerless socket-based messaging. A server binds the router and publisher endpoints; clients connect to those endpoints.

## Install

```shell
dotnet add package AnyProtocol.Protocol.ZeroMq
```

## Server

```csharp
link.AddTransport(ProtocolKey.ZeroMq, new ZeroMqMessagingProtocol(new ZeroMqProtocolOptions
{
    Role = ZeroMqRole.Server,
    RouterEndpoint = "tcp://*:5555",
    PublisherEndpoint = "tcp://*:5556"
}));
link.AddServer<IOrders, Orders>(server => server.UseProtocols(ProtocolKey.ZeroMq));
```

## Client

```csharp
link.AddTransport(ProtocolKey.ZeroMq, new ZeroMqMessagingProtocol(new ZeroMqProtocolOptions
{
    Role = ZeroMqRole.Client,
    RouterEndpoint = "tcp://orders.example:5555",
    PublisherEndpoint = "tcp://orders.example:5556"
}));
link.AddClient<IOrders>(client => client.UseProtocol(ProtocolKey.ZeroMq));
```

## Options and semantics

| `ZeroMqProtocolOptions` property | Default |
|---|---|
| `Role` | Required (`Client` or `Server`) |
| `RouterEndpoint` | Required |
| `PublisherEndpoint` | Required |
| `ClientIdentity` | Random Guid when omitted |
| `HighWatermark` | `1,000` |
| `SubscriptionQueueCapacity` | `1,000` |

- At-most-once delivery, volatile storage, and per-channel ordering.
- Publish/subscribe and competing consumer groups are supported.
- Request/reply and streaming are AnyProtocol emulations. Requests travel from the client's dealer
  socket to the server's router socket, and the server answers the same way, to the one client that
  asked. Only publications use the publisher and subscriber sockets.
- To route a reply, the server rewrites the `cl-reply-to` header of an inbound request so that it
  names the peer. Treat the header as an opaque address.
- There is no broker persistence, delivery acknowledgement, built-in reconnect state store, or non-destructive client readiness probe.
- Local subscription queues are bounded. While one is full the transport stops reading its socket,
  so pressure reaches ZeroMQ's own high watermark, while replies and other sends keep flowing. Size
  `SubscriptionQueueCapacity` with handler latency and payload size in mind.
- A send waits, without blocking the socket loop, while the client's send pipe is full. The server's
  publisher socket drops messages for a subscriber above `HighWatermark`, which is consistent with
  at-most-once delivery. A reply to a client that is gone or does not keep up is dropped too, and
  reported with event `1704` and a transport failure metric with stage `reply_dropped`.

## Version compatibility

The wire format and the socket used for each kind of message are not versioned or negotiated. Run the same AnyProtocol version on both ends, and replace servers and clients together.

See [Deployment](DEPLOYMENT.md) for endpoint and scaling guidance.
