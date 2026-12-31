# OutboxKit

[![ci](https://github.com/softvasco/outbox-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/softvasco/outbox-kit/actions/workflows/ci.yml)
[![nuget](https://img.shields.io/nuget/v/OutboxKit)](https://www.nuget.org/packages/OutboxKit)
[![license](https://img.shields.io/github/license/softvasco/outbox-kit)](LICENSE)

Transactional outbox and inbox for .NET. A message is saved in the same database transaction as the data that caused it, a relay delivers it at least once, and the consumer side makes sure it is handled once.

It has no handlers, routing or conventions of its own: you keep your code and call `EnqueueAsync`. PostgreSQL and SQL Server work the same way, and there are transports for RabbitMQ, Azure Service Bus, Azure Event Grid and Kafka. Still 0.x, so the API can change between minor versions.

```bash
dotnet add package OutboxKit
# plus the transport you use: OutboxKit.RabbitMQ, OutboxKit.AzureServiceBus, OutboxKit.AzureEventGrid or OutboxKit.Kafka
# and OutboxKit.EntityFrameworkCore or OutboxKit.AspNetCore if you need them
```

## Quickstart

One file, no broker: the transport prints to the console. You need Docker and the .NET 10 SDK. In an empty folder, start PostgreSQL and create the tables:

```bash
docker run -d --name outbox-quickstart -e POSTGRES_PASSWORD=quickstart -p 5433:5432 postgres:18
# give it a few seconds to start
curl -s https://raw.githubusercontent.com/softvasco/outbox-kit/main/schema/postgresql.sql | docker exec -i outbox-quickstart psql -U postgres
```

Save this as `quickstart.cs`:

```csharp
#:sdk Microsoft.NET.Sdk.Web
#:package OutboxKit@0.*
#:package Npgsql@10.*
#:property PublishAot=false

using Npgsql;
using OutboxKit;
using OutboxKit.Stores;

var builder = WebApplication.CreateBuilder(args);
var db = NpgsqlDataSource.Create("Host=localhost;Port=5433;Username=postgres;Password=quickstart");
var table = new OutboxTable();

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton(table);
builder.Services.AddSingleton(new MessageTypeRegistry([MessageTypeRegistration.For<OrderPlaced>("orders.placed")]));
builder.Services.AddSingleton<IMessageSerializer, JsonMessageSerializer>();
builder.Services.AddSingleton<OutboxMessageFactory>();
builder.Services.AddSingleton<IOutbox, AdoNetOutbox>();
builder.Services.AddSingleton<IOutboxStore>(new PostgreSqlOutboxStore(db, table));
builder.Services.AddSingleton<IMessageTransport, ConsoleTransport>();
builder.Services.AddOutboxDispatcher();

var app = builder.Build();

app.MapPost("/orders/{amount:decimal}", async (decimal amount, bool? fail, IOutbox outbox, CancellationToken ct) =>
{
    var order = new OrderPlaced(Guid.CreateVersion7(), amount);
    await using var connection = await db.OpenConnectionAsync(ct);
    await using var transaction = await connection.BeginTransactionAsync(ct);

    // your own INSERT goes here, on the same transaction
    await outbox.EnqueueAsync(order, transaction, cancellationToken: ct);

    if (fail == true)
    {
        return Results.Problem("rolled back, so nothing is sent");
    }

    await transaction.CommitAsync(ct);
    return Results.Ok(order);
});

app.Run("http://localhost:5190");

record OrderPlaced(Guid OrderId, decimal Amount);

class ConsoleTransport : IMessageTransport
{
    public Task SendAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        Console.WriteLine($"sent {message.Type} {message.Payload}");
        return Task.CompletedTask;
    }
}
```

A single-file app publishes with AOT by default, which turns off the reflection the JSON serializer uses. That's what the `PublishAot` line is for; a normal web project doesn't need it.

Run it, then place two orders from another terminal:

```bash
dotnet run quickstart.cs

curl -X POST http://localhost:5190/orders/11.50
curl -X POST "http://localhost:5190/orders/99?fail=true"
```

Within a second the first one shows up in the app's log as `sent orders.placed {...}`. The second is rolled back after the message was saved, so the message is gone too and nothing is sent. `docker rm -f outbox-quickstart` cleans up.

To send to a real broker, swap `ConsoleTransport` for one of the transports below. [Running the sample](#running-the-sample) has two services with RabbitMQ and an inbox.

## Why

A handler that saves an order and then publishes `OrderPlaced` to a broker does two writes that can't share a transaction. If the process dies between them, or the broker is down, the order exists and nobody hears about it. Publishing first is worse: the event goes out for an order that was rolled back.

The outbox fixes the producer side by writing the message to a table in the same transaction as the order. A relay reads that table and publishes. That gives at-least-once delivery, so the consumer side needs an inbox that remembers which messages it already handled.

Most .NET teams get this from a full messaging framework: MassTransit (commercial from v9), Wolverine or Brighter. Their outboxes work, but you take the framework's handlers, routing and conventions along with them. I want the outbox and inbox on their own, small enough to read in an evening, working the same way on SQL Server and PostgreSQL, with tests that kill the relay halfway through a batch.

## How it fits

```mermaid
flowchart LR
    subgraph producer[Producer service]
        handler[handler] -->|one transaction| db[(business tables<br/>+ outbox)]
        relay[relay] -->|lease a batch| db
    end
    relay -->|publish, at least once| broker[[broker]]
    subgraph consumer[Consumer service]
        broker --> inbox{seen this<br/>message id?}
        inbox -->|no| work[handle and record<br/>in one transaction]
        inbox -->|yes| skip[ack and skip]
        work --> cdb[(consumer tables<br/>+ inbox)]
    end
```

## Creating the tables

[schema/postgresql.sql](schema/postgresql.sql) and [schema/sqlserver.sql](schema/sqlserver.sql) create the outbox, inbox and parked message tables with their indexes. Copy the one you need into your migrations and drop the tables you don't use; both files are also in the NuGet package, under `schema/`. They skip whatever already exists, so running one on a database from an earlier version only adds the missing indexes.

With EF Core, `AddOutboxMessages` maps the outbox table with the same indexes, so they come with your next migration.

Don't leave the indexes out. With 200,000 sent rows still in the table, a claim of 100 messages took 93 ms on SQL Server without them and 6 ms with them ([docs/performance.md](docs/performance.md), [ADR 10](docs/adr/0010-partial-indexes-instead-of-partitions.md)).

## Saving a message

With ADO.NET, pass the transaction you already have. The row is written on its connection, so it commits or rolls back with your own writes:

```csharp
await using var transaction = await connection.BeginTransactionAsync(ct);
// ... insert the order with the same transaction
await outbox.EnqueueAsync(new OrderPlaced(order.Id), transaction, orderingKey: $"order-{order.Id}", ct);
await transaction.CommitAsync(ct);
```

With EF Core, map the table once and enqueue on the context. The message is only tracked; the next `SaveChanges` writes it together with your entities:

```csharp
protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.AddOutboxMessages();

db.Orders.Add(order);
dbContextOutbox.Enqueue(db, new OrderPlaced(order.Id));
await db.SaveChangesAsync(ct);
```

If your aggregates raise their own messages, implement `IHasOutboxMessages` on them and add the interceptor instead. Every `SaveChanges` takes the messages from the tracked entities and writes them in the same transaction:

```csharp
options.UseSqlServer(connectionString).AddInterceptors(new OutboxSaveChangesInterceptor(dbContextOutbox));

public IReadOnlyList<PendingOutboxMessage> TakeOutboxMessages()
{
    var taken = _raised.ToList();
    _raised.Clear();
    return taken;
}
```

Taking clears them, so saving the context twice doesn't write a message twice.

Both write the same table and columns (`outbox_messages` by default), so one service can use either.

## Sending messages

The dispatcher runs as a hosted service. It claims a batch of pending messages from an `IOutboxStore`, hands each one to your `IMessageTransport` in order, and marks it dispatched after the send succeeds:

```csharp
builder.Services.AddSingleton<IOutboxStore>(new PostgreSqlOutboxStore(NpgsqlDataSource.Create(connectionString), new OutboxTable()));
// or new SqlServerOutboxStore(SqlClientFactory.Instance.CreateDataSource(connectionString), new OutboxTable())
builder.Services.AddSingleton<IMessageTransport, ServiceBusTransport>();
builder.Services.AddOutboxDispatcher(o =>
{
    o.PollingInterval = TimeSpan.FromSeconds(1);
    o.BatchSize = 100;
    o.MarkBatchSize = 10;
    o.ClaimDuration = TimeSpan.FromSeconds(30);
    o.Retry = new OutboxRetryPolicy { MaxAttempts = 10, FirstDelay = TimeSpan.FromSeconds(1), MaxDelay = TimeSpan.FromMinutes(5) };
});
```

Every instance of the service can run the dispatcher. A claim sets `claimed_until` on the batch in one statement, using `FOR UPDATE SKIP LOCKED` on PostgreSQL and `READPAST` on SQL Server, so relays polling at the same time get different messages instead of waiting on each other. If an instance dies, its batch is claimed again once the claim runs out. [ADR 2](docs/adr/0002-claim-batches-with-a-lease.md) has the reasoning.

Messages with the same ordering key go out in the order they were saved. The claim skips a message while an older one for its key is still pending, so a batch holds at most one message per key and two relays never work on the same key. Messages for other keys, or with no key, aren't held up. "Saved" means `created_at`: the factory gives each message at least a microsecond more than the one before it, even when the clock reads the same or steps back, so a burst saved in one transaction keeps its order. Keep one `OutboxMessageFactory` per process (a singleton) for that to hold. [ADR 4](docs/adr/0004-ordering-per-key-in-the-claim-query.md) covers the trade-offs.

A full batch is followed by the next one straight away; it only waits for the polling interval once the outbox is drained. A failed send stops the batch, so later messages for the same key don't overtake it, and the dispatcher logs a warning naming the message, its attempt and when it is tried again. The failed message waits 1, 2, 4... seconds (capped at `MaxDelay`) before any relay takes it again, and the rest of the batch goes out once its claim runs out. After `MaxAttempts` failed sends the message is dead-lettered: it stays in the table with `dead_lettered_at` and `last_error` set, is never claimed again, and is logged as an error (event 2, `OutboxMessageDeadLettered`), the one to alert on. [ADR 3](docs/adr/0003-retries-and-dead-letters-in-the-outbox-table.md) explains why that lives in the same table. `MarkBatchSize` marks several sent messages in one `UPDATE`; the default is 1. Ten at a time drained the outbox about 4 times faster on PostgreSQL and 6 on SQL Server in [docs/performance.md](docs/performance.md), not counting the broker, and a relay that dies then sends up to ten messages again instead of one ([ADR 11](docs/adr/0011-mark-sent-messages-in-groups.md)). A crash between the send and the update sends that message again, which is why the consumer side needs an inbox; [docs/delivery.md](docs/delivery.md) lists every case where a message can arrive twice. [docs/failure-modes.md](docs/failure-modes.md) goes through every failure from saving to handling and what the library does about it.

To have the orchestrator restart a stuck relay, add the health check. It turns unhealthy when no batch has finished for `StalledAfter` (a minute by default). An empty outbox still finishes a batch on every poll, so going quiet means the store or the broker keeps failing:

```csharp
builder.Services.AddHealthChecks().AddOutboxDispatcher(failureStatus: HealthStatus.Degraded);
```

That check stays green for a relay that keeps sending but can't keep up. The backlog check covers that case: it reads the pending rows on each probe and fails when the oldest one has waited longer than `maxAge` (five minutes by default). The data on the result has `pending` and `oldestPendingAge`. It needs a store that can read its backlog, as the PostgreSQL and SQL Server stores can:

```csharp
builder.Services.AddHealthChecks()
    .AddOutboxDispatcher()
    .AddOutboxBacklog(maxAge: TimeSpan.FromMinutes(2), failureStatus: HealthStatus.Degraded);
```

Each probe is one `COUNT(*)` over the pending rows, so keep it on a readiness or status endpoint rather than a liveness probe hit every second.

On a laptop, one relay sends about 500 to 700 messages a second through SQL Server once the batch is 10 or more; each message still has its own update, so bigger batches gain little. The numbers for both databases are in [docs/performance.md](docs/performance.md).

## Dead letters

A dead-lettered message waits in the table until someone decides what to do with it. `OutboxKit.AspNetCore` maps three endpoints for that, on top of any store that implements `IOutboxDeadLetters` (both database stores do):

```csharp
app.MapOutboxDeadLetters().RequireAuthorization("outbox-admin");
```

| | |
|---|---|
| `GET /outbox/dead-letters?limit=50` | the dead letters, oldest first, with payload, attempts and the last error (limit 1 to 500) |
| `POST /outbox/dead-letters/{id}/retry` | back in the queue with its attempts at zero; 404 if it isn't dead-lettered |
| `DELETE /outbox/dead-letters/{id}` | deleted for good; 404 if it isn't dead-lettered |

They change what gets sent, so put them behind an admin policy. A retried message keeps its `last_error` until the next failure overwrites it. It also goes out after any newer message for the same key, since a dead letter stops holding its key back; if the consumer cares about order per key, check what it already handled before retrying.

In the sample I stopped RabbitMQ, placed an order, marked its message dead-lettered in the database and started the broker again. No invoice came, the list showed the message with the AMQP error, and after the retry (204) the invoice arrived; a second retry of the same id answered 404.

## Cleaning up

Dispatched rows are only useful for a while, and a table that grows forever slows down the claim. `AddOutboxRetention` deletes them in the background:

```csharp
builder.Services.AddSingleton<IOutboxRetentionStore>(new PostgreSqlOutboxStore(NpgsqlDataSource.Create(connectionString), new OutboxTable()));
builder.Services.AddOutboxRetention(o =>
{
    o.RetainFor = TimeSpan.FromDays(7);
    o.Interval = TimeSpan.FromHours(1);
    o.BatchSize = 1000;
});
```

It deletes one batch at a time and skips rows another transaction holds, so it doesn't block the relays. Pending and dead-lettered messages are never touched.

The inbox grows the same way, and `AddInboxRetention` cleans it:

```csharp
builder.Services.AddSingleton<IInboxRetentionStore>(new SqlServerInboxRetentionStore(dataSource, new InboxTable()));
builder.Services.AddInboxRetention(o => o.RetainFor = TimeSpan.FromDays(14));
```

Once a row is gone, a copy of that message arriving later is handled again. So `RetainFor` has to be longer than any message can still turn up after its first delivery: the outbox's retries (minutes with the defaults), a dead-lettered message someone requeues days later, or a broker redelivering after a long outage. The default is 14 days. The index on `handled_at` in the schema script keeps the delete from scanning the table.

## Transports

Each broker is its own package, so an app only restores the client it uses ([ADR 5](docs/adr/0005-one-package-per-transport.md)).

| | In-memory | RabbitMQ | Azure Service Bus | Kafka | Azure Event Grid |
|---|---|---|---|---|---|
| Package | `OutboxKit` | `OutboxKit.RabbitMQ` | `OutboxKit.AzureServiceBus` | `OutboxKit.Kafka` | `OutboxKit.AzureEventGrid` |
| Client | none | RabbitMQ.Client 7 | Azure.Messaging.ServiceBus 7 | Confluent.Kafka 2 | Azure.Messaging.EventGrid 5 |
| Outbox id | on the message | `MessageId` | `MessageId` | `outbox-message-id` header | CloudEvents `id` |
| Type | on the message | `Type`, default routing key | `Subject` | `outbox-type` header | CloudEvents `type` |
| Ordering key | on the message | `outbox-ordering-key` header | `outbox-ordering-key` property, optionally `SessionId` | record key, so one partition | `partitionkey` attribute and default `subject`, but no order |
| Sent when | written to the channel | the broker confirms (mandatory publish) | the send call returns | all in-sync replicas ack | the publish call returns |
| Time limit | none | `ConfirmTimeout`, 10s | `SendTimeout`, 10s | `SendTimeout`, 10s | `SendTimeout`, 10s |
| Broker drops a resend | no | no | with duplicate detection on | only the producer's own retries | no |

All of them pass the same contract tests, described in [CONTRIBUTING](CONTRIBUTING.md#adding-a-transport).

## Sending to RabbitMQ

`OutboxKit.RabbitMQ` publishes each message on a channel with publisher confirms, so a send only counts once the broker has it:

```csharp
var factory = new ConnectionFactory { Uri = new Uri(builder.Configuration.GetConnectionString("rabbitmq")!) };
builder.Services.AddSingleton(await factory.CreateConnectionAsync());
builder.Services.AddRabbitMqTransport(o => o.Exchange = "orders");
```

Messages go out persistent, with the outbox id as `MessageId`, the registered type as `Type` and as the default routing key, and the ordering key in an `outbox-ordering-key` header. They're published as mandatory, so a message no queue is bound for comes back as a failed send and gets retried, instead of being dropped by the exchange. A nack, or no confirm within `ConfirmTimeout` (10 seconds by default, well under the 30 second claim), fails the send the same way. The connection is yours: the transport opens one channel on it and opens a new one if the broker closes it.

## Sending to Azure Service Bus

`OutboxKit.AzureServiceBus` sends to one queue or topic through the `ServiceBusClient` you register:

```csharp
builder.Services.AddSingleton(new ServiceBusClient(builder.Configuration.GetConnectionString("servicebus")));
builder.Services.AddServiceBusTransport(o => o.EntityName = "orders");
```

The outbox id goes out as `MessageId` and the registered type as `Subject`, so subscriptions can filter on it. Turn on duplicate detection on the queue or topic and the broker drops a message the relay sent twice inside the detection window, such as the resend after a send that timed out but had reached the broker. The consumer still needs the inbox for anything older than the window. The ordering key travels as an `outbox-ordering-key` application property. Set `OrderingKeyAsSessionId` and it's also the `SessionId`, which a session-enabled entity needs to hand one key's messages to one consumer in order; keys longer than the 128 characters a session id allows fail the send. The client retries on its own, so `SendTimeout` (10 seconds by default) caps the whole send, retries included, to keep it inside the claim.

## Sending to Azure Event Grid

`OutboxKit.AzureEventGrid` publishes CloudEvents to a custom topic through the `EventGridPublisherClient` you register:

```csharp
builder.Services.AddSingleton(new EventGridPublisherClient(
    new Uri(builder.Configuration["EventGrid:Topic"]!), new DefaultAzureCredential()));
builder.Services.AddEventGridTransport(o =>
{
    o.Source = "/orders";
    o.Subject = message => $"eu/{message.OrderingKey}";   // optional, the ordering key by default
});
```

Create the topic with the CloudEvents 1.0 input schema. The outbox id is the event `id` and the registered type its `type`, so a subscription can ask for some types only, or filter on the start or end of the subject. The payload has to be JSON.

Event Grid doesn't keep order, not even for one ordering key. If a consumer needs that, use Service Bus sessions or Kafka. It also retries on its own when a subscriber fails, for up to 24 hours by default, and drops the event after that unless the subscription has a dead-letter destination. The retries carry the same `id`, so the inbox handles them like any other copy. The tests run against a community simulator, not against Azure ([ADR 12](docs/adr/0012-event-grid-sends-cloudevents.md)).

## Sending to Kafka

`OutboxKit.Kafka` builds its own producer from the `ProducerConfig` you give it:

```csharp
builder.Services.AddKafkaTransport(o =>
{
    o.Producer.BootstrapServers = builder.Configuration.GetConnectionString("kafka");
    o.Topic = _ => "orders";
});
```

Unlike the others it doesn't take a client from the container, because the settings that make it safe live in the producer: it always runs with idempotence on and `acks=all`, whatever the config says, so the producer's own retries can't write a record twice or reorder it ([ADR 8](docs/adr/0008-kafka-transport-owns-an-idempotent-producer.md)). The ordering key is the record key, so one key stays on one partition and keeps its order; the outbox id, the type and the content type go in headers. Topics aren't created on first send unless you set `AllowAutoCreateTopics`, so a wrong topic name fails the send and gets retried. `SendTimeout` (10 seconds by default) becomes the producer's message timeout, which caps a send with its retries.

## Handling a message once

The relay delivers at least once, so a consumer can get the same message twice. The inbox records each message id per consumer in the same transaction as the handler's writes:

```csharp
var inbox = new SqlServerInbox(new InboxTable(), TimeProvider.System);   // or PostgreSqlInbox

await using var connection = await dataSource.OpenConnectionAsync(ct);
await using var transaction = await connection.BeginTransactionAsync(ct);

var handled = await inbox.HandleOnceAsync(message.MessageId, "billing", transaction, async (tx, ct) =>
{
    // the handler's own writes, on tx
}, ct);

await transaction.CommitAsync(ct);
// ack the message either way: false means this consumer already handled it
```

The id is recorded before the handler runs. A second delivery arriving at the same time waits on that row until the first transaction ends, then skips the handler if it committed or runs it if it rolled back. A handler that throws rolls back its work and the record together, so the redelivery does the work. Each consumer name keeps its own record, so two services can share one table.

A handler that gives the same result the second time on its own, such as an upsert by business id or an update guarded by status, doesn't need the inbox. [ADR 7](docs/adr/0007-inbox-or-natural-idempotency.md) says when to use which.

On PostgreSQL a duplicate key fails the whole transaction, so the insert uses `ON CONFLICT DO NOTHING` instead of catching the error. On SQL Server the existence check runs `WITH (UPDLOCK, HOLDLOCK)`, because under read committed snapshot a plain check doesn't see the first delivery's uncommitted row, and the second insert would then fail on the primary key instead of returning false.

## Poison messages

A message the handler can never handle comes back until the broker gives up on it. Rather than leave it in the broker's dead-letter queue, the consumer can park it in its own database and ack it, so the messages behind it get through:

```csharp
var parked = new SqlServerParkedMessages(dataSource, new ParkedMessageTable());   // or PostgreSqlParkedMessages

// after the handler threw and the delivery count says this was the last try
await using var transaction = await connection.BeginTransactionAsync(ct);
await parked.ParkAsync(new ParkedMessage(message.MessageId, "billing", message.Subject, body, ex.Message, now), transaction, ct);
await transaction.CommitAsync(ct);
// then ack it
```

Once the handler is fixed, `ListAsync("billing", 50)` shows what's waiting and `ReplayAsync` runs the handler on one message, through the inbox and in the same transaction that removes it. To drop a message, `TakeAsync` it and commit. [ADR 6](docs/adr/0006-park-poison-messages-in-the-consumer-database.md) explains why this lives next to the inbox and not in the broker.

## Testing without a broker

`InMemoryTransport` keeps what the dispatcher sends in a channel, in send order, so a test can enqueue in a real transaction, run the dispatcher and read the messages back:

```csharp
var transport = new InMemoryTransport();
builder.Services.AddSingleton<IMessageTransport>(transport);

// ... save an order, let the dispatcher run
var sent = await transport.Sent.ReadAsync(ct);
Assert.Equal("orders.placed", sent.Type);
```

It never fails a send, so a test for retries or dead letters still needs a transport that throws.

## Crash tests

The claim that nothing is lost is tested by killing a real process. `tests/OutboxKit.CrashHost` is a small console app that the tests start against a PostgreSQL container and that dies with `Environment.FailFast` at one of four points, so no `finally` block, disposal or flush gets to run:

| Killed | Left behind | What the next relay does |
|---|---|---|
| inside the transaction, before the commit | nothing: the order and the message roll back together | nothing to send |
| right after the commit, before any send | the order and its outbox row, both committed | sends it once |
| after claiming the batch, before the send | a claimed row nobody is sending | waits for the claim to run out, then sends it once |
| after the broker got the message, before the row was marked | an unmarked row, already at the broker | sends it again with the same id, so the broker sees it twice |

The last row is why the consumer needs the inbox. The tests are in `tests/OutboxKit.Tests/Crashes`.

A second test freezes the broker instead of the relay. It saves 30 messages over three ordering keys, pauses the RabbitMQ container with `docker pause`, lets the relay fail against it for a while and then unpauses it. Every message has to arrive, none dead-lettered, and per key the first arrival of each message has to be in the order it was saved. A send that timed out can still reach the broker after the pause, so a repeat is allowed; an overtake isn't.

Writing it found a bug: after the first publish timed out, the RabbitMQ client kept the next one waiting past its token, so the relay stopped retrying until the broker was back. A timed-out publish now drops its channel and the next send opens a fresh one.

## Tracing

The span that saves a message is stored with it (a `trace_parent` column), so the send and the consumer join that trace even when the relay runs much later or on another instance. Add the source to your tracer provider:

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource(OutboxTracing.SourceName));
```

Each send is a producer span named `send {type}`, and every transport puts a `traceparent` header on the message. On the consumer side, start a span from that header:

```csharp
using var span = OutboxTracing.StartProcess("orders.placed", messageId, traceParentFromHeader);
```

Tables created before this need `ALTER TABLE outbox_messages ADD trace_parent varchar(55) NULL`. The reasoning is in [ADR 0009](docs/adr/0009-trace-context-stored-with-the-message.md).

## Metrics

The relay records on a meter named `OutboxKit`:

| Instrument | Type | What it counts |
|---|---|---|
| `outbox.messages.sent` | counter | messages the broker accepted, tagged with `outbox.message.type` |
| `outbox.sends.failed` | counter | sends that threw; the message is tried again later |
| `outbox.messages.dead_lettered` | counter | messages that ran out of attempts |
| `outbox.dispatch.latency` | histogram, seconds | time from saving a message to the broker accepting it |
| `outbox.messages.pending` | gauge | messages not yet sent or dead-lettered |
| `outbox.messages.oldest_pending.age` | gauge, seconds | how long the oldest of those has waited |

The counters and the histogram come with `AddOutboxDispatcher`. The two gauges need a background read of the table, which you turn on separately:

```csharp
builder.Services.AddOutboxBacklogMetrics(o => o.Interval = TimeSpan.FromSeconds(30));
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMeter(OutboxMetrics.MeterName));
```

When a `MessageTypeRegistry` is registered, the counters of each of its types start at zero, so the first failure after a deploy shows up as an increase.

The latency histogram is the one I'd alert on first: a relay that is up but slow shows there long before the pending gauge grows.

### Grafana dashboard

[docs/grafana/outbox-kit.json](docs/grafana/outbox-kit.json) has a panel for each of these. Import it in Grafana (Dashboards, New, Import) and pick a Prometheus data source that gets the metrics over OTLP or from the OpenTelemetry Collector, with the usual names (`outbox_messages_sent_total`).

![The dashboard during a broker outage of about a minute: pending messages climb to 1,100, then drain once the broker is back](docs/grafana/outbox-kit.png)

That is the sample orders API at about 20 orders a second with RabbitMQ stopped for about a minute. The pending panels take the highest reading of all instances, because each one reads the same table.

## Running the sample

`samples/` has the whole path running locally under Aspire: an orders API that saves each order and its `OrderPlaced` message in one PostgreSQL transaction, the relay sending to a RabbitMQ topic exchange, and a billing service that issues one invoice per order through the inbox. The two services use separate databases on the same server, and Aspire starts PostgreSQL and RabbitMQ in Docker:

```bash
dotnet run --project samples/OutboxKit.Sample.AppHost

curl -X POST http://localhost:5180/orders -H "Content-Type: application/json" \
  -d '{"customer":"Ana","amount":11.50,"currency":"EUR"}'
curl http://localhost:5181/invoices
```

To see the point of the outbox, stop the RabbitMQ container (`docker stop` on the `rabbitmq-...` one) and place an order. The API still answers 201, because it only wrote to its own database. The relay logs failed sends, and once the container is started again the invoice shows up. I ran exactly that while writing the sample: the order placed during the outage had its invoice when I checked 45 seconds after RabbitMQ came back.

Both services export traces to the Aspire dashboard. One order is one trace there: `POST /orders` in the API, `send orders.placed` from the relay, and `process orders.placed` in billing.

The orders API also exports the `OutboxKit` metrics and has both health checks on `/health`, with the backlog limit at one minute. With RabbitMQ stopped, `/health` turned Unhealthy about a minute after the first failed send and went back to Healthy once the broker was up and the backlog drained.

`samples/load/run.sh 300 600` puts the orders API under load with k6 and prints how long messages waited in the outbox. The results are in [docs/performance.md](docs/performance.md#the-whole-path-under-load).

The tables are created at startup to keep the sample short. A real service would ship them as migrations.

## What's in it

- An `IOutbox` that enqueues inside the caller's transaction, with ADO.NET or EF Core.
- A relay that leases batches with `SKIP LOCKED` on PostgreSQL and `READPAST` on SQL Server, so several instances can run at once.
- Retries with backoff, and a dead-letter state with endpoints to list, retry and discard.
- Ordering per key.
- Transports behind one port: in-memory for tests, RabbitMQ, Azure Service Bus, Azure Event Grid and Kafka.
- An inbox keyed by message id and consumer name, with its own cleanup, and a table to park poison messages and replay them.
- Traces from the save to the consumer, metrics for the relay and two health checks.
- The same contract tests run against both databases with Testcontainers, and crash tests that kill a real process mid-dispatch.

What's left before 1.0 is settling the public API.

## Building

```bash
dotnet build
dotnet test
```

Needs the .NET 10 SDK. The store tests start PostgreSQL and SQL Server in Docker through Testcontainers.
