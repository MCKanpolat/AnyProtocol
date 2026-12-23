# Security

AnyProtocol supplies message metadata hooks; it does not establish identity, terminate TLS, store secrets, issue tokens, encrypt payloads, or create network policy.

Large-payload providers are optional application infrastructure. Their credentials never travel in
an envelope; see [large payload offload](LARGE_PAYLOADS.md#redis-sizing-and-security) for namespace,
TTL, integrity, memory, and ACL requirements.

## Tokens and permissions

Implement `IAuthTokenProvider` and add `AuthTokenFilter` to the client pipeline:

```csharp
var tokenProvider = new WorkloadTokenProvider();
builder.Services.AddSingleton<IAuthTokenProvider>(tokenProvider);

builder.Services.AddAnyProtocol(link => link
    // serializer, transport, and contract registrations
    .AddClientFilter(new AuthTokenFilter(tokenProvider)));
```

On outbound messages the filter calls `GetTokenAsync` and, for a non-empty result, writes `HeaderNames.AuthToken` (`cl-auth-token`).

Mark protected operations:

```csharp
[RequirePermission("orders.read")]
ValueTask<Order> GetAsync(GetOrder request, CancellationToken cancellationToken);
```

Register an `IAuthorizationProvider`; no filter is needed. Every call to a protected operation is checked before its body is loaded or deserialized, on every transport, so a caller without permission cannot make the server do that work:

```csharp
public sealed class TokenAuthorizationProvider(ITokenValidator tokens) : IAuthorizationProvider
{
    public async ValueTask<bool> CheckPermissionsAsync(
        AuthorizationContext context,
        CancellationToken cancellationToken)
    {
        var principal = await tokens.ValidateAsync(
            context.Headers[HeaderNames.AuthToken],
            cancellationToken);
        return principal is not null && context.Permissions.All(principal.IsInRole);
    }
}

builder.Services.AddScoped<IAuthorizationProvider, TokenAuthorizationProvider>();
```

`AuthorizationContext` carries the required permissions, the message headers, the contract method, and the protocol the call arrived on. The provider is resolved from the scope of the call, so a scoped service can pass the authenticated principal on to the handler. It is responsible for validating issuer, audience, signature, and expiry. Host startup fails with the protected operation names when no provider is registered. A denied check faults with `permission_denied`.

## Inbox deduplication

For at-least-once one-way delivery, add `InboxDeduplicationFilter` to the server pipeline and
register its named `IMessageDeduplicationStore`. The filter requires `cl-message-id` and keys the
record by consumer (consumer group and event type, or contract method) and message ID, so services
sharing a store never suppress each other.

| Inbox record | Delivery |
|---|---|
| Absent or expired lease | Runs the handler and renews the lease every `LeaseDuration / 3` |
| Completed | Skipped and acknowledged |
| Leased by another owner | Waits and takes over if that owner disappears |

Only a successful handler completes the record; a failure releases it for redelivery. Waiting does not
count against the delivery policy, and shutdown gives a waiting message back to the broker.
`LeaseDuration` (30 seconds) is how soon the message of a crashed worker is taken over, not a limit on
handler duration. If the record cannot be completed after a successful handler, the message is still
acknowledged; the failure is logged (`InboxUpdateFailed`) and counted in `anyprotocol.inbox.failures`,
as is a lease that cannot be renewed (`InboxLeaseLost`). Use `RedisMessageDeduplicationStore` across
replicas; the in-memory store is process-local and is not a distributed guarantee.

## MCP is opt-in

Contract methods are not MCP tools unless marked `[McpTool]`, and no MCP listener is created unless the host explicitly calls one of:

```csharp
services.AddAnyProtocolMcp();
app.MapAnyProtocolMcp("/mcp");
```

or:

```csharp
services.AddAnyProtocolMcpStdio();
```

Treat MCP metadata (`ReadOnly`, `Destructive`, `Idempotent`, `OpenWorld`) as client-facing declarations, not enforcement. Apply host authentication/authorization to `/mcp`, limit exposed tools, and secure the parent process for stdio mode.

## TLS and transport ownership

| Transport | Security owner |
|---|---|
| REST | ASP.NET Core/Kestrel or reverse proxy for server TLS; `HttpClient` handler for client certificates and validation |
| gRPC | ASP.NET Core/Kestrel or reverse proxy; `GrpcChannel`/HTTP handler on the client |
| Kafka | `ProducerConfig`/`ConsumerConfig`, broker listeners, SASL/TLS, ACLs, and topic policy |
| RabbitMQ | `amqps` URI/client TLS plus broker virtual hosts, users, permissions, policies, and network controls |
| ZeroMQ | Deployment network or explicitly configured NetMQ security outside AnyProtocol; the built-in options expose endpoints only |
| InMemory | Process boundary and host permissions |

Never send `cl-auth-token` over plaintext or an untrusted broker/network. AnyProtocol does not reject insecure endpoints.

## Secrets and logging

- Read credentials from a secret provider or injected configuration; do not put them in source, topic names, transport names, contract names, or exception messages.
- Restrict Kafka configuration and REST/gRPC handler diagnostics from logging headers.
- Inject RabbitMQ URIs from a secret provider and redact user-info; restrict configure/write/read permissions to required exchange and queue patterns.
- `LoggingFilter` omits payloads and credentials by default.
- `AnyProtocolLogRedactor` can redact common token/password/key names and connection-string credentials, but it is not automatically applied to all application or third-party logs.
- `AnyProtocolLogRedactor.Payload(true, payload)` returns Base64 payload data. Enabling it is an explicit application decision and may expose personal or secret data.
- Kafka and RabbitMQ dead letters preserve the message body by default and carry only allowlisted headers and generic error fields; restrict dead-letter read and purge permissions, or configure `DeadLetterEnvelopeFactory` to omit or fingerprint the body.

## Threat-oriented deployment checklist

- Enforce TLS and authenticated peers at every network boundary.
- Validate tokens and permissions server-side; mark every protected method `[RequirePermission]` and register an `IAuthorizationProvider`.
- Protect REST, gRPC, health, and MCP endpoints with deliberate routing and network policy.
- Configure Kafka SASL/TLS, ACLs, replication, retention, and dead-letter access; disable automatic topic creation where required.
- Configure RabbitMQ TLS, a dedicated virtual host/user, least privilege, queue limits, and DLQ access; do not expose the management UI publicly.
- Do not expose ZeroMQ bind ports publicly without an authenticated encrypted boundary.
- Treat messages as untrusted input; register request validators and install `ValidationFilter`
  explicitly, then cap payload/request sizes in hosts and brokers. See
  [validation configuration](CONFIGURATION.md#validation-error-handling-and-message-metadata).
- Bound inline, stored, and total-stream payload sizes; alert on storage failures and integrity faults.
- A client retries only `[Idempotent]` methods, but the delivery policy retries every one-way handler: make those idempotent or configure a durable inbox.
- Use generated `JsonSerializerContext` metadata for Native AOT and avoid permissive polymorphic deserialization.
- Bound shutdown and operation timeouts; alert on faults, retries, dead letters, and readiness loss.
- Review exporter and third-party instrumentation settings for header, query-string, payload, and exception leakage.
