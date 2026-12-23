# Configuration reference

AnyProtocol keeps contract and implementation registration code-first. Named client and server registrations can overlay their protocol selections from `IConfiguration`, including environment-variable providers.

```json
{
  "AnyProtocol": {
    "Clients": {
      "OrdersClient": { "Protocol": "Grpc" }
    },
    "Servers": {
      "OrdersServer": { "Protocols": ["Rest", "Grpc", "Mcp"] }
    }
  }
}
```

```csharp
builder.Services.AddAnyProtocol(
    builder.Configuration.GetSection("AnyProtocol"),
    link => link
        .UseSerializer(new TextJsonMessageSerializer())
        .AddRestServer(ProtocolKey.Rest)
        .AddGrpcServer(ProtocolKey.Grpc)
        .AddClient<IOrders>("OrdersClient")
        .AddServer<IOrders, Orders>("OrdersServer"));
```

The configuration section overrides only protocol selections; serializers, transports, contract types, implementations, filters, timeouts, and retries stay in code. Missing entries preserve code defaults. Unknown registration keys, missing client protocol values, empty server protocol arrays, unknown protocols, and duplicate protocols fail atomically during registration.

## Core builder defaults

| API | Default |
|---|---|
| `ClientOptionsBuilder.UseProtocol` | `ProtocolKey.Default` |
| `ServerOptionsBuilder.UseProtocols` | `[ProtocolKey.Default]` |
| `EventOptionsBuilder.UseProtocol` | `ProtocolKey.Default` |
| Client timeout | 30 seconds |
| Client maximum attempts | 1 |
| Client attempt timeout | the timeout; the timeout divided by the attempts for a retried method |
| Deadline tolerance | 1 second |
| Event channel | `anyprotocol.event.{event-type-in-kebab-case}` |
| Event consumer group | `null` |
| Required ordering | `TransportOrdering.None` |
| `ServerOptionsBuilder.WithConcurrency` | 8 per channel; 1 with `PerChannel` ordering |
| `ServerOptionsBuilder.WithStreamIdleTimeout` | 30 seconds; see [streaming](TRANSPORT_SEMANTICS.md#streaming-and-backpressure) |
| `EventOptionsBuilder.WithConcurrency` | 1 per handler |
| `SubscriptionOptions.MaxConcurrency` (transport SPI) | 1 |
| `SubscriptionOptions.ConsumerGroup` | `null` |
| Large payload offload | Disabled |

`UseSerializer` and every referenced transport are required. Protocol keys are case-insensitive and duplicates fail configuration. `UseTransport` and `AddTransport` also accept a plain string name.

Large payload offload is enabled only with `UseLargePayloadOffload`. It requires a named
`ILargePayloadStore`, positive `MaxInlinePayloadBytes` and `TimeToLive`, and a
`MaxStoredPayloadBytes` greater than the inline threshold. See [large payload offload](LARGE_PAYLOADS.md).

`ProtocolKey` provides `Default`, `Rest`, `Grpc`, `Mcp`, `Kafka`, `RabbitMq`, `ZeroMq`, and `InMemory`. Use `ProtocolKey.Create(name)` for custom protocols or named instances. One contract cannot select the same native server transport type through two keys because that would create ambiguous REST or gRPC routes.

Clients select one protocol. Servers select one or more protocols in a single logical registration:

```csharp
link.AddServer<IOrders, Orders>(server => server.UseProtocols(
    ProtocolKey.Rest,
    ProtocolKey.Grpc,
    ProtocolKey.Mcp));
```

Validation is atomic: if any selected protocol is unknown or lacks a capability required by any contract method, configuration build fails and no partial endpoint set is exposed. If MCP is selected, host startup also requires `AddAnyProtocolMcp()` plus `MapAnyProtocolMcp()`, or `AddAnyProtocolMcpStdio()`; an incomplete exposure stops the host.

## Events

A handler implements `IEventConsumer<TEvent>`. Returning acknowledges the delivery, throwing fails the attempt:

```csharp
public sealed class ShipOrder(IShipping shipping) : IEventConsumer<OrderPlaced>
{
    public ValueTask ConsumeAsync(
        OrderPlaced @event,
        EventContext context,
        CancellationToken cancellationToken)
        => shipping.ShipAsync(@event.OrderId, context.MessageId, cancellationToken);
}
```

`EventContext` carries the message id, the publisher's correlation id, the channel, the headers, and the attempt number. The id stays the same on every delivery; the attempt number counts the retries of one delivery and starts over when the broker delivers the message again.

`AddEventHandler<TEvent, THandler>` subscribes a handler and also registers `IEventPublisher<TEvent>`. A service that only publishes registers the publisher alone:

```csharp
link.AddEventPublisher<OrderPlaced>(events => events.UseProtocol(ProtocolKey.Kafka));
```

One event can have several handlers in one service, each with its own consumer group, and each group receives every event:

```csharp
link.AddEventHandler<OrderPlaced, BillOrder>(events => events.ConsumerGroup("billing"));
link.AddEventHandler<OrderPlaced, ShipOrder>(events => events.ConsumerGroup("shipping"));
```

An event is published to one place. When its handlers use different transports or channels, startup fails until `AddEventPublisher` says which one.

## Concurrency

`WithConcurrency` sets how many messages a subscription handles at once:

```csharp
link.AddServer<IOrders, Orders>(server => server
    .UseProtocol(ProtocolKey.RabbitMq)
    .WithConcurrency(16));
link.AddEventHandler<OrderPlaced, ShipOrder>(events => events
    .UseProtocol(ProtocolKey.Kafka)
    .ConsumerGroup("shipping")
    .WithConcurrency(3));
```

- A server subscribes once per channel. Contracts that share a channel must not configure
  different values.
- `RequireOrdering(TransportOrdering.PerChannel)` rejects a value above 1 at startup.
- Kafka runs one consumer per unit of concurrency and never more than the topic has partitions.
  Ordering per partition is kept.
- Handlers above 1 run concurrently in separate scopes. Make shared state thread-safe.
- REST, gRPC, and MCP hosts ignore the setting; the web server decides their concurrency.

## Transport options

### InMemory

`new InMemoryMessagingProtocol()` uses `InMemoryProtocolOptions` with:

| Option | Default |
|---|---|
| `DeliveryDelay` | `TimeSpan.Zero` |
| `FaultInjector` | `null` |

These options are intended for process-local execution and deterministic fault/delay testing.

### REST

`RestMessagingProtocol` accepts either `HttpClient` plus an `IMessageSerializer`, or `IHttpClientFactory` plus a serializer and `clientName`; both forms accept `routePrefix` and an optional fallback HTTP method resolver. The prefix defaults to `/anyprotocol`, and methods without explicit REST or ASP.NET Core metadata default to `POST`.

`AddRestServer("rest")` registers the server transport. `AddAnyProtocolRest(options => ...)` controls the ASP.NET Core endpoint surface: `MapOperationEndpoints` enables typed operation routes, `DocumentationContentType` controls request/response metadata, and the fallback route and HTTP method resolvers apply when a contract has no explicit metadata. `MapAnyProtocol("/anyprotocol")` supplies the server prefix. Operation endpoints are disabled by default; see [REST / HTTP protocol](REST.md) for examples and precedence rules.

Channels cannot contain `{`, `}`, `?`, `#`, empty path segments, or whitespace-only segments.

### gRPC

`GrpcMessagingProtocol(GrpcChannel channel, bool disposeChannel = false)` or `GrpcMessagingProtocol(CallInvoker)` configures the client. A `CallInvoker` cannot report channel connectivity, so readiness is `Unknown`. `AddGrpcServer("grpc")` and `MapAnyProtocolGrpc()` have no transport options.

### Kafka

| `KafkaProtocolOptions` property | Default |
|---|---|
| `BootstrapServers` | Required |
| `ClientId` | `anyprotocol-{random Guid:N}` |
| `TopicPrefix` | `null` |
| `AutoCreateTopics` | `true` |
| `TopicPartitions` | 3 |
| `TopicReplicationFactor` | 1 |
| `ReplyTopicRetention` | 5 minutes |
| `DeadLetterSuffix` | `.dead-letter` |
| `EnableDeadLetter` | `true` |
| `DeadLetterEnvelopeFactory` | `DeadLetterEnvelopeFactory` (keeps the body) |
| `SubscriptionStartupTimeout` | 30 seconds |
| `ConsumerPollInterval` | 100 milliseconds |
| `ProducerFlushTimeout` | 10 seconds |
| `ProducerConfig` / `ConsumerConfig` | Empty ordinal dictionaries |

The built producer starts with idempotence enabled and `Acks.All`; `ProducerConfig` overrides are applied afterward. Consumers always store an offset only after its message was handled and commit stored offsets in the background (`auto.commit.interval.ms`, 100 ms unless overridden); see [Kafka](KAFKA.md#register). Topic names are limited to 249 ASCII letters/digits plus `.`, `_`, and `-`.

### ZeroMQ

| `ZeroMqProtocolOptions` property | Default |
|---|---|
| `Role` | Required (`Client` or `Server`) |
| `RouterEndpoint` | Required |
| `PublisherEndpoint` | Required |
| `ClientIdentity` | `null` (a random Guid is used) |
| `HighWatermark` | 1,000 |
| `SubscriptionQueueCapacity` | 1,000 |

The high watermark and the subscription queue capacity must be positive.

### RabbitMQ

| `RabbitMqProtocolOptions` property | Default |
|---|---|
| `ConnectionUri` | Required absolute `amqp`/`amqps` URI |
| `ClientProvidedName` | `anyprotocol-{random Guid:N}` |
| `ExchangeName` | `anyprotocol` |
| `RoutingKeyPrefix` | `null` |
| `PrefetchCount` | 32 |
| `EnableDeadLetter` | `true` |
| `DeadLetterSuffix` | `.dead-letter` |
| `DeadLetterEnvelopeFactory` | `DeadLetterEnvelopeFactory` (keeps the body) |
| `ConfirmTimeout` | 10 seconds |
| `ReadinessTimeout` | 2 seconds |
| `NetworkRecoveryInterval` | 5 seconds |
| `ShutdownTimeout` | 10 seconds |

```csharp
var uri = builder.Configuration["ANYPROTOCOL_RABBITMQ_URI"]
    ?? throw new InvalidOperationException("RabbitMQ URI is required.");

link.AddRabbitMq(new RabbitMqProtocolOptions
{
    ConnectionUri = new Uri(uri),
    ExchangeName = builder.Configuration["ANYPROTOCOL_RABBITMQ_EXCHANGE"] ?? "orders"
});
```

The application owns these example environment names. Never print the URI because it may contain credentials.

## Serializers

- `TextJsonMessageSerializer()` uses `JsonSerializerOptions.Default`.
- `TextJsonMessageSerializer(JsonSerializerOptions)` uses the supplied options.
- `TextJsonMessageSerializer(JsonSerializerContext)` is the Native AOT-safe form.
- `MessagePackMessageSerializer` uses `ContractlessStandardResolver.Options`.

All serialization failures are wrapped in `SerializationFailedException`. Producer and consumer processes must agree on serializer and message shape.

## Validation, error handling, and message metadata

Request validation is opt-in. Register a validator in DI and add `ValidationFilter` to the
server pipeline; registering a validator alone does not activate it:

```csharp
public sealed class GetOrderValidator : IRequestValidator<GetOrder>
{
    public ValueTask<IValidationResult> ValidateAsync(
        GetOrder request,
        CancellationToken cancellationToken = default)
    {
        var result = new ValidationResult();
        if (string.IsNullOrWhiteSpace(request.Id))
        {
            result.AddError(new ValidationError("Id is required.", nameof(GetOrder.Id)));
        }

        return ValueTask.FromResult<IValidationResult>(result);
    }
}

services.AddScoped<IRequestValidator<GetOrder>, GetOrderValidator>();
services.AddAnyProtocol(link => link
    // serializer, transports, and contracts
    .AddServerFilter(new ValidationFilter()));
```

An invalid result becomes an `AnyProtocolValidationException` with fault code
`validation_failed` and structured error details. REST maps this fault to HTTP 400. The filter
resolves validators from the current handler scope, so scoped validators are supported.

Register `IErrorHandler` implementations in DI when the application needs audit, alerting, or
custom error reporting. AnyProtocol invokes them for handler, materialization, fault-delivery,
and dead-letter error paths; an error handler failure is logged and does not replace the
original operation fault.

The default `IMessageIdGenerator` emits GUID `N` strings and the default envelope factory owns
message ID, `SentAt`, correlation, and reply metadata. Override these services before
`AddAnyProtocol` when the application needs a different policy:

```csharp
services.AddSingleton<IMessageIdGenerator, UlidMessageIdGenerator>();
services.AddSingleton<IMessageEnvelopeFactory, CustomMessageEnvelopeFactory>();
```

The ULID implementation is supplied by the optional `AnyProtocol.MessageIdGenerator.Ulid`
package. Custom envelope factories should preserve the standard metadata contract; use the
[metadata generation allowlist](METADATA_ALLOWLIST.md) when deciding which identifiers may be
application-generated.

## Timeout, retry, and idempotency

`WithTimeout(TimeSpan)` sets the client request timeout and rejects non-positive values. `WithRetry(int maxAttempts)` sets total attempts, not retry count, and rejects values below one.

For explicit pipeline control:

```csharp
link.AddClientFilter(new TimeoutFilter(TimeSpan.FromSeconds(10)));
link.AddClientFilter(new RetryFilter(new RetryOptions
{
    MaxAttempts = 3,
    InitialDelay = TimeSpan.FromMilliseconds(100),
    MaxDelay = TimeSpan.FromSeconds(5),
    JitterFactor = 0.2,
    MaxTotalTime = TimeSpan.FromSeconds(20)
}));
```

## Timeouts, retries, and deadlines

```csharp
link.AddClient<IOrders>(client => client
    .UseProtocol(ProtocolKey.RabbitMq)
    .WithTimeout(TimeSpan.FromSeconds(30))      // the whole call
    .WithRetry(3)                               // only [Idempotent] methods
    .WithAttemptTimeout(TimeSpan.FromSeconds(5)));
```

- `WithTimeout` is the budget of the whole call, retries included.
- `WithAttemptTimeout` limits one attempt. When unset, a retried method gets the budget divided by
  the number of attempts, so an attempt that times out can be tried again.
- A timeout, a connection failure, and a fault with `Retryable = true` are retried. REST 408, 429,
  502, 503, and 504 responses are retryable, and a `Retry-After` header delays the next attempt. A
  `Retry-After` longer than the remaining budget fails the call at once. gRPC `Unavailable`,
  `DeadlineExceeded`, `ResourceExhausted`, and `Aborted` are retried; other statuses surface as
  `AnyProtocolFaultException` with a `grpc_` code.
- `RetryOptions` of a hand-built `RetryFilter` default to one attempt, 100 ms initial delay, 5 s
  maximum delay, 0.2 jitter, and no total-time limit. The attribute does not store idempotency keys
  or deduplicate delivery.

These settings belong to the client. A server never retries a request; it answers with a fault.

Each attempt carries its deadline in `cl-deadline`. A server does not execute a request that is past
it, cancels a handler whose deadline passes, and counts both in `anyprotocol.messaging.expired`.
One-way messages ignore the deadline: they are durable work, however long they were queued.
`link.UseDeadlineTolerance` (default 1 second) covers clock differences between hosts.

## Delivery policy of one-way messages

Events, and sends that expect no reply, have nobody to answer. The bus decides what happens when
their handler fails:

```csharp
link.AddEventHandler<OrderPlaced, ShipOrder>(events => events
    .UseProtocol(ProtocolKey.RabbitMq)
    .ConsumerGroup("shipping")
    .WithDelivery(new DeliveryPolicy
    {
        MaxAttempts = 8,
        MaxDelay = TimeSpan.FromSeconds(30)
    }));
```

`AddServer` options offer the same `WithDelivery` for one-way contract methods.

| `DeliveryPolicy` property | Default |
|---|---|
| `MaxAttempts` | 5, including the first |
| `InitialDelay` | 100 ms, doubled after each attempt |
| `MaxDelay` | 5 seconds |
| `JitterFactor` | 0.2 |
| `ShouldRetry` | `DeliveryFailureClassifier.IsTransient` |
| `DiscardFailedMessages` | `false` |

- A handler acknowledges a message by returning and refuses it by throwing.
- The default classifier treats deserialization, validation, non-retryable faults, and
  non-retryable large-payload failures as permanent; everything else is retried.
- Attempts run inside the delivery, so other consumer groups do not see the message again. A
  retrying message keeps its place in its subscription until it settles.
- A permanent or exhausted message goes to the transport's dead-letter channel with its body and
  `cl-dead-letter-attempts`. It is acknowledged only after that write is confirmed. When dead-lettering
  is disabled, the subscription stops and readiness reports `NotReady` instead of losing the message.
- Transports without a dead-letter channel (InMemory, ZeroMQ), and policies with
  `DiscardFailedMessages`, drop the message, log `UnhandledMessageError`, and count it in
  `anyprotocol.messaging.discarded`.
- Shutdown ends a pending backoff and leaves the message with the broker.
- REST and gRPC hosts attempt once, because their caller is waiting and retries itself.

A dead-lettered large payload keeps only its store reference. Set the payload `TimeToLive` longer
than the time you need to inspect and replay the dead-letter channel.

The dead-letter envelope keeps the body and an allowlist of framework headers. Configure the
transport's `DeadLetterEnvelopeFactory` to omit or fingerprint the body, or to keep application
headers. Credential headers are never copied:

```csharp
DeadLetterEnvelopeFactory = new DeadLetterEnvelopeFactory(
    bodyPolicy: DeadLetterBodyPolicy.Omit,
    allowedHeaders: [.. DeadLetterEnvelopeFactory.DefaultAllowedHeaders, "x-tenant"])
```

Configure a durable inbox separately:

```csharp
services.AddAnyProtocolRedisDeduplicationStore("inbox", options =>
{
    options.ConnectionString = configuration.GetConnectionString("Redis");
    options.KeyPrefix = "orders:inbox";
});
services.AddAnyProtocol(link => link
    // serializer, transports, and contracts
    .AddServerFilter(new InboxDeduplicationFilter(new InboxDeduplicationOptions
    {
        StoreName = "inbox",
        LeaseDuration = TimeSpan.FromSeconds(30),
        Retention = TimeSpan.FromDays(1)
    })));
```

`ISchemaRegistry` is the provider-neutral contract for centralized schema versions. The built-in
`InMemorySchemaRegistry` and `JsonSchemaCompatibilityChecker` support deterministic local
backward/forward/full compatibility checks:

```csharp
var registry = new InMemorySchemaRegistry();
await registry.RegisterAsync(
    subject: "orders",
    format: "json-schema",
    definition: "{}",
    compatibility: SchemaCompatibilityMode.Backward);
```

The registry is caller-managed and is not automatically wired into transports or serializers.
Production deployments can supply a durable registry adapter without changing contract code;
the built-in registry is intended for local composition and tests.

## Lifecycle

`AddAnyProtocol` registers `AnyProtocolHostedService`. Host startup calls `IAnyProtocolBus.StartAsync`; shutdown calls `StopAsync`. Startup subscribes event and emulated-server routes before changing the state to `Started`. Failure rolls back created subscriptions and throws an `AggregateException`. Shutdown first stops taking messages, lets admitted handlers finish within `ShutdownOptions.DrainTimeout`, cancels what is left, and then disposes subscriptions; disposal additionally disposes transports. [Graceful shutdown](DEPLOYMENT.md#graceful-shutdown) lists the steps.

## Environment example

Read configuration explicitly and construct typed options:

```csharp
var kafka = new KafkaProtocolOptions
{
    BootstrapServers = builder.Configuration["ANYPROTOCOL_KAFKA_BOOTSTRAP_SERVERS"]
        ?? throw new InvalidOperationException("Kafka bootstrap servers are required."),
    TopicPrefix = builder.Configuration["ANYPROTOCOL_KAFKA_TOPIC_PREFIX"],
    AutoCreateTopics = builder.Configuration.GetValue(
        "ANYPROTOCOL_KAFKA_AUTO_CREATE_TOPICS",
        false)
};

builder.Services.AddAnyProtocol(link => link
    .UseSerializer(new TextJsonMessageSerializer())
    .AddKafka(kafka));
```

Example process values:

```shell
ANYPROTOCOL_KAFKA_BOOTSTRAP_SERVERS=kafka-0:9092,kafka-1:9092
ANYPROTOCOL_KAFKA_TOPIC_PREFIX=orders
ANYPROTOCOL_KAFKA_AUTO_CREATE_TOPICS=false
```

These names are examples owned by the application, not reserved framework keys.

## Startup validation errors

Configuration fails before the service provider is returned when:

- no serializer is configured;
- a contract or event references an unknown transport;
- a server, request/reply, stream, consumer group, partition key, or required ordering is unsupported by the selected transport;
- an event has multiple partition keys, or its key is unreadable/indexed;
- per-partition ordering is required without a partition key on every operation;
- the same server route is registered more than once on one transport;
- a transport name is duplicated;
- timeout, retry, concurrency, Kafka, RabbitMQ, REST route, codec, or ZeroMQ option validation fails;
- Native AOT generated registration or serializer metadata is incomplete.
- a large-payload policy has invalid bounds/TTL or its named store is not registered.
