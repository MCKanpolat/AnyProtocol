# Transport semantics

This document mirrors the implemented `TransportSemantics` profiles. A `true` capability describes framework-observable behavior; it is not a claim about application-level exactly-once processing, remote cancellation, or external security.

## Authoritative profiles

| Transport | Delivery | Ordering | Durability | Pub/sub | Competing | Native req/reply | Native stream | Partitioning | Backpressure | Cancellation |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| InMemory | At most once | Per channel | Volatile | Yes | Yes | No | No | No | Yes | Yes |
| REST client/server | At most once | None | Volatile | No | No | Yes | No | No | Yes | Yes |
| gRPC client/server | At most once | None | Volatile | No | No | Yes | Yes | No | Yes | Yes |
| Kafka | At least once | Per partition | Durable | Yes | Yes | No | No | Yes | Yes | Yes |
| RabbitMQ | At least once | Per channel | Durable | Yes | Yes | No | No | No | Yes | Yes |
| ZeroMQ | At most once | Per channel | Volatile | Yes | Yes | No | No | No | Yes | Yes |

All unspecified `TransportSemantics` Boolean properties are `false`.

## Delivery, ordering, and durability

- **At most once** means AnyProtocol does not redeliver after a failed accepted send. Loss remains possible on process, connection, or peer failure.
- **Kafka at least once** uses producer idempotence and `Acks.All`, stores an offset only after successful handling, and commits stored offsets in the background, so a killed process can also see messages it finished shortly before. Handler re-execution remains possible.
- **RabbitMQ at least once** uses persistent mandatory confirmed publishing, manual acknowledgements, and a durable dead-letter exchange. Handler re-execution remains possible.
- **Per channel** applies to the transport's send path; concurrent handlers (`WithConcurrency` above 1) can complete out of order. RPC subscriptions default to 8 and events to 1.
- **Per partition** is Kafka's boundary. `[PartitionKey]` is supported only by Kafka and is required on every operation when `RequireOrdering(PerPartition)` is configured.
- Volatile transports do not survive process restart. Kafka durability still depends on broker replication, retention, acknowledgements, and topic configuration.

There is no exactly-once application guarantee.

## Failure handling

One owner decides. A transport acknowledges a delivery when its handler returns and leaves it unacknowledged when the handler throws; it never retries or dead-letters by itself. The bus applies the [delivery policy](CONFIGURATION.md#delivery-policy-of-one-way-messages) to one-way messages and answers failed requests with a fault. A subscription that stops without being asked is logged, counted in `anyprotocol.transport.failures`, and reported as `NotReady`.

## Shutdown and drain

Inbound work stops first, running handlers finish next, and the outbound side closes last. Until then a draining handler can still publish events and call other services, and a running stream still receives its credit. What has not finished after `ShutdownOptions.DrainTimeout` is canceled; a canceled delivery is not acknowledged, so a durable transport delivers it again. A message waiting in a delivery backoff or for another owner's inbox lease is given back at once. [Graceful shutdown](DEPLOYMENT.md#graceful-shutdown) lists the steps and timeouts.

## Fan-out and competing consumers

InMemory and ZeroMQ deliver ungrouped subscriptions to every subscriber. Subscribers with the same non-null `ConsumerGroup` compete, with one group member selected per message.

Kafka creates a unique group when `ConsumerGroup` is null, producing fan-out across subscriptions; such a subscription starts at the end of the topic, while a named group that is new starts with the oldest retained message. An explicit shared group delegates competition and partition assignment to Kafka. `SubscriptionOptions.MaxConcurrency` creates that many consumers for a subscription, up to the topic's partition count.

RabbitMQ uses a server-named exclusive auto-delete queue for a null group, so each subscription receives a copy. A named group maps to one stable durable queue, so its consumers compete. Prefetch bounds unacknowledged delivery; concurrency above 1 can complete messages out of order.

REST and gRPC server transports dispatch mapped requests and do not expose subscriptions, fan-out, or consumer groups.

## Request/reply

REST and gRPC implement `IRequestReplyTransport`; gRPC also implements `IStreamingTransport`. InMemory, Kafka, RabbitMQ, and ZeroMQ emulate request/reply using a unique `_anyprotocol.reply.*` subscription. Each attempt carries its own `cl-request-id`, which the reply copies and which alone matches the two; `cl-correlation-id` belongs to the application and is only carried, so concurrent calls may share it. A positive client timeout defaults to 30 seconds.

Kafka reply topics default to five-minute retention. The other emulated transports have no durable reply storage.

## Streaming and backpressure

gRPC uses native server streaming and its own flow control. InMemory, Kafka, RabbitMQ, and ZeroMQ emulate streams over publish/subscribe, with sequence numbers and completion and fault envelopes.

Emulated streams are flow controlled by credit:

- The request states in `cl-stream-credit` how many items the client can buffer (32 by default). The server sends at most that many and then waits.
- The client grants new credit as its consumer takes items: after half the buffer, or a second after the previous grant. The reply subscription that all streams of a client share therefore never waits for one consumer.
- Each server instance listens on a private `_anyprotocol.control.*` channel, which every stream reply names in `cl-stream-control`.
- A consumer that leaves its stream early, by `break`, cancellation, or timeout, sends a cancellation, and the server cancels the token of that stream's handler. Handlers should observe it.
- A stream whose consumer takes no further item within `StreamIdleTimeout` (30 seconds, `WithStreamIdleTimeout`) is closed with the fault `stream_idle_timeout`, event `1607`, and the `anyprotocol.messaging.streams.abandoned` metric. This also covers a client that vanished.

The client's `WithTimeout` still bounds a whole stream, so give long streams a longer one. A stream request is acknowledged when its stream ends, so on Kafka a running stream occupies its request partition: give a channel with long streams as many partitions as streams should run at once.

REST does not support streaming contracts. Backpressure means local async writes wait when bounded transport/stream buffers are full; it does not guarantee bounded memory in every internal or broker queue.

## Cancellation

All built-in profiles set `SupportsCancellation = true`: public async operations honor their cancellation token while sending, receiving, waiting, or dispatching. REST and gRPC pass cancellation to their client calls. Kafka and ZeroMQ cancellation cannot recall a message already accepted by a broker/socket. Emulated unary requests send no remote cancellation; emulated streams do.

## Readiness

Readiness is separate from `TransportSemantics`:

| Transport | Readiness behavior |
|---|---|
| InMemory | Ready until disposed |
| REST server | Ready only after `MapAnyProtocol` marks endpoints mapped |
| REST client | Not assessed (does not implement `ITransportReadiness`) |
| gRPC server | Ready only after `MapAnyProtocolGrpc` marks the service mapped |
| gRPC client with `GrpcChannel` | Connects and checks `ConnectivityState.Ready` |
| gRPC client with `CallInvoker` | Unknown |
| Kafka | Ready when broker metadata returns at least one broker; fixed 2-second metadata timeout |
| RabbitMQ | Ready when the connection, channel, and durable exchange are available; bounded by `ReadinessTimeout` |
| ZeroMQ server | Ready while the socket loop runs and bound successfully |
| ZeroMQ client | Unknown because no non-destructive peer probe exists |

`Unknown` does not fail the aggregate AnyProtocol readiness check; `NotReady` does.

## Known limitations

- InMemory is process-local and intended for local execution/testing.
- REST has no subscriptions or streams.
- gRPC exposes unary and server-streaming dispatch, not publish/subscribe.
- Kafka topic auto-creation defaults are development-oriented; at-least-once delivery requires idempotent handlers.
- RabbitMQ ordering requires a single active consumer/handler per queue; redeliveries and recovery require idempotent handlers.
- ZeroMQ has no broker persistence, delivery acknowledgements, built-in reconnect state store, or non-destructive client peer readiness.
- Consumer groups, retries, and `[Idempotent]` do not provide deduplication.
- Ordering requirements are exact matches: requesting `PerChannel` does not accept a `PerPartition` profile, or vice versa.
