# Kafka protocol

`AnyProtocol.Protocol.Kafka` maps logical channels to Kafka topics and uses consumer groups for competing consumers. It is the durable, partition-aware choice for event streams and horizontally scaled workers.

## Install and run locally

```shell
dotnet add package AnyProtocol.Protocol.Kafka
docker compose -f samples/docker-compose.yml up -d
```

## Register

```csharp
builder.Services.AddAnyProtocol(link => link
    .UseSerializer(new TextJsonMessageSerializer())
    .AddKafka(new KafkaProtocolOptions
    {
        BootstrapServers = "localhost:9092",
        TopicPrefix = "orders"
    })
    .AddClient<IOrders>(client => client.UseProtocol(ProtocolKey.Kafka))
    .AddServer<IOrders, Orders>(server => server.UseProtocols(ProtocolKey.Kafka)));
```

Use broker addresses reachable from the workload network, not container-local `localhost`, in production.

## Options

| `KafkaProtocolOptions` property | Default |
|---|---|
| `BootstrapServers` | Required |
| `TopicPrefix` | `null` |
| `AutoCreateTopics` | `true`; see [Reply and stream topics](#reply-and-stream-topics) before turning it off |
| `TopicPartitions` | `3` |
| `TopicReplicationFactor` | `1` |
| `ReplyTopicRetention` | 5 minutes |
| `EnableDeadLetter` | `true` |
| `DeadLetterEnvelopeFactory` | `DeadLetterEnvelopeFactory` (keeps the body) |
| `ProducerFlushTimeout` | 10 seconds |

Producer idempotence and `Acks.All` are enabled by default. An offset is stored only after its message was handled (`enable.auto.offset.store` is `false`), and the client commits stored offsets in the background every 100 ms, before a partition is given up, and on shutdown. A commit per message would limit a partition to one broker round trip per message. A process that is killed reads the messages of its last interval again. `ConsumerConfig` may change `auto.commit.interval.ms`; the two `enable.auto.*` settings are fixed.

A handler that throws leaves the offset uncommitted: the consumer seeks back to it and reads it again after a backoff (100 ms, doubling to 5 s). Messages received through the bus follow the [delivery policy](CONFIGURATION.md#delivery-policy-of-one-way-messages), which retries in place and writes a failed message to `{topic}.dead-letter` before committing. A consumer that cannot go on logs `SubscriptionFaulted` and makes readiness `NotReady`.

## Consumer supervision

A handler may run longer than `max.poll.interval.ms`: after 500 ms the consumer pauses its partitions and keeps polling until the handler finishes, then stores the offset and resumes. A rebalance waits up to 5 seconds for the running handler so that its offset can be committed; after that the message can also reach the partition's new owner.

| Error | Behavior |
|---|---|
| Recoverable consume error | `ConsumeFailed` warning, backoff up to 5 seconds, consumption continues |
| Commit rejected after a rebalance | `AcknowledgementRejected` warning; the message is delivered again |
| Fatal or unexpected consumer error | `SubscriptionFaulted`, readiness `NotReady`, a new consumer after 1 to 30 seconds (`SubscriptionRestarted`) |
| Dead-lettering disabled for a failed message | The consumer stops and stays `NotReady` |

## Semantics

- At-least-once delivery and durable topics.
- Ordering is per partition; use `[PartitionKey]` when partition ordering matters.
- Publish/subscribe, competing consumers, and backpressure are supported.
- Handler re-execution remains possible; make handlers idempotent.

## Consumer groups

Instances that share a consumer group divide the messages between them, and a new group starts with the oldest retained message. A subscription without a group is a broadcast: every instance receives what is published while it listens, starting at the end of the topic, so a restart does not replay history. It logs `UngroupedSubscription` when it starts. Give a subscription a group if it must not miss messages published while it was down.

## Reply and stream topics

Request/reply and streaming are emulated with topics that are private to one bus instance: a client's `{prefix}._anyprotocol.reply.{id}` and `{prefix}._anyprotocol.stream.{id}`, and the `{prefix}._anyprotocol.control.{id}` on which a server of streams takes their credit and cancellation. They have one partition and the `ReplyTopicRetention` retention, only their subscriber creates them, and it deletes them when it stops. Deleting needs the `Delete` permission on the prefix; without it the client logs `TransportCleanupFailed`.

Because the names are new on every start, they cannot be provisioned beforehand. With `AutoCreateTopics = false` the broker must create topics on demand (`auto.create.topics.enable=true`); otherwise a server of streaming contracts fails to start, and a client's first request fails, with an `InvalidOperationException` that says so.

A client that crashes leaves its topics behind, and a reply that arrives after its client stopped can recreate one on a broker that creates topics on demand. Records expire with the retention, the empty topic stays. Remove leftovers while no client is running, because the pattern also matches the topics of live ones:

```shell
kafka-topics --bootstrap-server broker:9092 --delete --topic '.*_anyprotocol\.(reply|stream|control)\..*'
```

See [Deployment](DEPLOYMENT.md) for broker networking and [Transport semantics](TRANSPORT_SEMANTICS.md) for the full guarantee matrix.
