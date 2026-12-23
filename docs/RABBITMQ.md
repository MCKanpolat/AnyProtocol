# RabbitMQ transport

`AnyProtocol.Protocol.RabbitMq` provides durable topic routing, publisher-confirmed sends, fan-out subscriptions, competing consumer groups, manual acknowledgements, confirmed dead-lettering, readiness, automatic connection/topology recovery, and graceful shutdown.

## Install and run locally

```shell
dotnet add package AnyProtocol.Protocol.RabbitMq
docker compose -f samples/docker-compose.yml up -d rabbitmq
```

The development broker listens on AMQP port `5672`; its management UI is at `http://localhost:15672`. The Compose credentials are development-only.

## Register

Read the URI from injected configuration and never log it:

```csharp
var uri = configuration["AnyProtocol:RabbitMq:Uri"]
    ?? throw new InvalidOperationException("RabbitMQ URI is required.");

link.AddRabbitMq(new RabbitMqProtocolOptions
{
    ConnectionUri = new Uri(uri),
    ExchangeName = "orders",
    PrefetchCount = 32
});
```

The default key is `ProtocolKey.RabbitMq`; overloads accept another `ProtocolKey` or string for multiple isolated instances.

## Topology

The transport declares one durable topic exchange named by `ExchangeName`. A channel becomes a routing key, optionally prefixed by `RoutingKeyPrefix`.

- `ConsumerGroup = null` creates a server-named exclusive, auto-delete queue. Every such subscription receives a copy (fan-out).
- A named group creates a durable queue `{exchange}.{routing-key}.{group}`. Subscribers using that group compete for each message.
- When dead-lettering is enabled, `{exchange}{DeadLetterSuffix}` is a durable topic exchange and queue bound with `#`.

AMQP entity names are limited to 255 UTF-8 bytes. Use stable group names for durable workers and unique exchange/prefix values to isolate environments.

## Delivery lifecycle

Sends use persistent messages, mandatory routing, and publisher confirmations. `SendAsync` succeeds only after RabbitMQ accepts and routes the publish; unroutable messages and confirm timeouts fail the call.

Consumers use manual acknowledgements and never retry or dead-letter on their own. A handler that returns is acknowledged. A handler that throws leaves the message unacknowledged: the transport waits (100 ms, doubling to 5 s while failures continue) and returns it to the queue. A cancellation or shutdown returns it at once.

Messages received through the bus follow the [delivery policy](CONFIGURATION.md#delivery-policy-of-one-way-messages): attempts run inside one delivery, and a permanent or exhausted message is confirmed to the dead-letter exchange before the original is acknowledged. A failed dead-letter publish returns the original to the queue.

A subscription that cannot go on (dead-lettering disabled for a failed message, or the broker canceled the consumer) logs `SubscriptionFaulted` and makes readiness `NotReady`.

Dead-letter metadata includes the source channel, exception type, generic `Handler execution failed.` text, and the number of attempts. It excludes stack traces, exception messages, and credentials. The body is preserved, so protect the DLQ.

## Options

| `RabbitMqProtocolOptions` property | Default |
|---|---|
| `ConnectionUri` | Required absolute `amqp`/`amqps` URI |
| `ClientProvidedName` | `anyprotocol-{random Guid:N}` |
| `ExchangeName` | `anyprotocol` |
| `RoutingKeyPrefix` | `null` |
| `PrefetchCount` | `32` |
| `EnableDeadLetter` | `true` |
| `DeadLetterSuffix` | `.dead-letter` |
| `DeadLetterEnvelopeFactory` | `DeadLetterEnvelopeFactory` (keeps the body) |
| `ConfirmTimeout` | 10 seconds |
| `ReadinessTimeout` | 2 seconds |
| `NetworkRecoveryInterval` | 5 seconds |
| `ShutdownTimeout` | 10 seconds |

`WithConcurrency` on the server or event registration controls asynchronous handlers per subscription (8 for RPC, 1 for events). `PrefetchCount` bounds unacknowledged messages on its channel. Start with prefetch near handler concurrency and tune from observed latency, broker memory, and handler duration.

## TLS, identity, and permissions

Use `amqps` in production and inject the URI from a secret provider. Give the application a dedicated virtual host/user with configure/write/read permissions limited to its exchange and queue patterns. RabbitMQ TLS validation, client certificates, authentication, policies, quotas, and network controls remain deployment responsibilities.

Avoid credentials in client names, exchange names, routing keys, group names, exception messages, or logs. Do not expose the management port publicly.

## Readiness, recovery, and shutdown

`RabbitMqMessagingProtocol` implements `ITransportReadiness`. The probe is ready only when the connection, channel, and exchange are available; caller cancellation propagates, while broker failures return a sanitized `NotReady` result. The client enables automatic connection and topology recovery using `NetworkRecoveryInterval`.

On shutdown the bus stops taking messages, lets running handlers finish within `ShutdownOptions.DrainTimeout`, cancels the rest, and disposes subscriptions before the publisher channel and connection close. Closing those is bounded by `ShutdownTimeout`. A delivery that was not acknowledged returns to its queue. Configure the host and orchestrator termination grace period above the [bus timeouts](DEPLOYMENT.md#graceful-shutdown) plus `ShutdownTimeout` and application cleanup time.

## Troubleshooting

- **Unroutable publish:** ensure a queue is bound for the channel before sending, or start the consumer first.
- **Repeated delivery:** expected under at-least-once semantics; make handlers idempotent and add application deduplication where required.
- **No parallelism:** increase `WithConcurrency`, `PrefetchCount`, and worker replicas; one queue still delivers each message to one consumer.
- **Messages in DLQ:** inspect `cl-dead-letter-source`, `cl-dead-letter-error-type`, and `cl-dead-letter-attempts`; keep body access restricted.
- **Not ready:** verify URI reachability, TLS trust, virtual-host permissions, exchange policy, and broker health without printing the URI.
- **Slow confirms:** inspect broker disk alarms, quorum/policy configuration, network latency, and publisher throughput. The current publisher channel intentionally serializes confirmed sends, so one transport instance publishes one message per confirm round trip, however many callers send at once. On a single development machine that was about 3,000 messages per second.

RabbitMQ's AnyProtocol profile is at least once, durable, and ordered per channel only with a single active consumer/handler. Concurrent consumers can complete out of order. Request/reply and streaming are framework emulations, not native capability flags.
