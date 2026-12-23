# Architecture

This is the living architecture inventory for the current source tree. It intentionally lists only
projects and boundaries that exist in the solution.

## Runtime flow

```mermaid
flowchart LR
    Contract["Contract + generated descriptor"] --> Plan["LinkBuilder / RuntimePlan"]
    Plan --> Client["Client proxy + outbound filters"]
    Plan --> Server["Inbound route table + server filters"]
    Client --> Transport["Capability-specific transport"]
    Transport --> Server
    Server --> Handler["Scoped handler"]
    Server --> Inbox["Optional inbox store"]
    Contract --> Schema["Optional schema registry"]
```

`RuntimePlan` is the immutable composition boundary. Contract shape, selected protocols, ordering,
partitioning, native hosting, generated metadata, and serializer requirements are validated before
the bus starts. Microsoft DI adds startup gates for protected routes, inbox store registrations, and
native host exposure before `AnyProtocolHostedService` starts subscriptions.

## Who decides about a failed message

The core decides, the transport carries it out. The handler contract between them has two outcomes:
return acknowledges, throw does not.

```mermaid
flowchart TD
    M["Transport receives a message"] --> A{"Inbound admission"}
    A -- closed --> N["Not acknowledged: the broker delivers it again"]
    A -- open --> E["Delivery policy"]
    E --> I{"Inbox, when configured"}
    I -- completed --> ACK["Acknowledged"]
    I -- leased elsewhere --> W["Wait for the lease"] --> I
    I -- acquired or none --> H["Handler in a new scope"]
    H -- succeeded --> ACK
    H -- "transient, attempts left" --> B["Backoff"] --> E
    H -- "permanent or exhausted" --> DLQ["Dead-letter write"]
    DLQ -- confirmed --> ACK
    DLQ -- failed --> N
    H -- "canceled by shutdown" --> N
```

A request has a caller to answer, so a failed request is answered with a fault and not retried by
the server.

## Invariants

1. A message is acknowledged only when its handler succeeded, its inbox record is completed, or its
   dead-letter write is confirmed.
2. A subscription that stops without being asked is visible in the log, in the metrics, and in
   readiness.
3. A failing or slow handler does not stop another subscription, another consumer group, or a
   transport's receive loop.
4. On shutdown inbound work stops first, running work finishes next, and the outbound side closes last.
5. The application's correlation id is carried and never used to match a reply.
6. A transport neither retries nor dead-letters on its own.

## Stream flow control

gRPC streams natively. Every other transport emulates streams: the client grants credit, the server
sends only what it was granted, and a private control channel carries new credit and cancellation
back to the instance that serves the stream. One slow or vanished consumer therefore costs its own
stream and nothing else. See [streaming](TRANSPORT_SEMANTICS.md#streaming-and-backpressure).

## Package boundaries

The solution contains 29 source projects.

- `AnyProtocol.Abstraction` owns application contracts, authorization/validation contracts, message
  metadata, schema contracts, and fault types. The former single-purpose
  `Authorization.Abstraction` and `Validation.Abstraction` assemblies were merged here.
- `AnyProtocol` owns runtime composition, routing, dispatch, filters, in-memory inbox/schema
  providers, lifecycle, and generated-registry integration.
- `Protocol.Abstraction`, `Serializer.Abstraction`, `Encoder.Abstraction`, `Storage.Abstraction`,
  `DependencyInjection.Abstraction`, and `Logging.Abstraction` remain independent provider SPIs;
  `Storage.Abstraction` owns the provider-neutral inbox/deduplication and large-payload store
  contracts. `Logging.Abstraction` is paired with the optional Microsoft logging adapter.
- `MessageIdGenerator.Ulid` is an optional provider for ULID message identifiers; the core default
  remains a GUID-based generator.
- REST, gRPC, Kafka, RabbitMQ, ZeroMQ, InMemory, and MCP remain independently deployable adapters.
- Generator and code-fix projects remain `netstandard2.0` compiler extensions.

Core, abstraction, serializer, encoder, and InMemory packages target `net8.0`, `net10.0`, and `net11.0`.
Adapters that depend on .NET 10 hosting or third-party runtime surfaces continue to target
`net10.0` until their compatibility matrix is verified.

## Cross-cutting guarantees

- Protected server methods cannot start without an `IAuthorizationProvider`. A request is
  authorized first, then its stored payload is loaded and its body deserialized, and only then do
  application filters and the handler run.
- `InboxDeduplicationFilter` acquires a provider-neutral lease, renews it while the handler runs,
  completes it only after handler success, and releases it after failure. A delivery whose message is
  leased elsewhere waits instead of acknowledging. In-memory and Redis providers implement the same
  contract.
- `ISchemaRegistry` versions schemas and delegates format-specific compatibility decisions. The
  built-in JSON Schema checker applies conservative backward, forward, and full object-shape rules.
- Shared transport conformance tests cover send/subscribe, fan-out, competing consumers,
  cancellation, readiness, headers, bodies, and declared semantics for InMemory, Kafka, and
  RabbitMQ; bus conformance tests run InMemory, Kafka, RabbitMQ, and ZeroMQ behind
  `AddAnyProtocol`. Native REST and gRPC, and role-oriented ZeroMQ, also have their own suites.
- Packable projects run .NET package validation. Historical API baseline comparison is intentionally
  disabled while breaking changes are allowed.

## Verification profiles

`dotnet test AnyProtocol.slnx` starts Kafka, RabbitMQ, and Redis Testcontainers when no external
connection is supplied. Set `ANYPROTOCOL_REQUIRE_BROKER_TESTS=true` to turn unavailable container
infrastructure into a failure instead of a skip. `dotnet pack` runs package validation for packable
projects.
