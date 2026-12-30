# Failure modes

Every failure I know of along the path from saving a message to handling it, and what the library does about each one. [delivery.md](delivery.md) covers the guarantee itself (at least once, never lost after commit); this page is the list to check when something looks wrong in production.

## Saving the message

| What fails | What happens | What you see |
| --- | --- | --- |
| The business transaction rolls back | The outbox row rolls back with it, so nothing is sent | Nothing. That's the point of the outbox ([ADR 1](adr/0001-transactional-outbox.md)) |
| The process dies before the commit | Same as a rollback | Nothing (crash test, first row) |
| The message type isn't registered | `UnknownMessageTypeException` when the message is created, before anything is written | The exception in the caller, with the type's name |
| A type name is longer than the column | `MessageTypeRegistry` refuses it when it's built | An `ArgumentOutOfRangeException` from the registry, usually at startup |
| `AdoNetOutbox` gets a transaction that already completed | `InvalidOperationException`, nothing written | The exception in the caller |
| `SaveChanges` fails after the interceptor moved the messages | The messages stay tracked as added rows, so a retried `SaveChanges` writes them once | Nothing extra; a retry saves them with the entities |

## The relay

| What fails | What happens | What you see |
| --- | --- | --- |
| The database is down when the relay polls | The claim throws, the service logs it and polls again after `PollingInterval`. Nothing changes in the table | `Outbox dispatch failed` errors until it's back |
| The relay dies holding a batch | The rows keep `claimed_until`; once it passes, any relay claims them again | A delay of up to `ClaimDuration` (30 seconds by default), then normal sends (crash test, third row) |
| The relay dies after the broker accepted a message and before the row was marked | The row is still pending, so it's sent again after its claim runs out, with the same id | A duplicate at the consumer, which the inbox drops (crash test, last row) |
| Marking the row dispatched fails (database down, failover) | The send already happened, the exception goes to the service log, and the row is sent again later | A duplicate, as above |
| Two relays poll at once | `FOR UPDATE SKIP LOCKED` on PostgreSQL, `READPAST` on SQL Server: each takes different rows | Nothing; both work ([ADR 2](adr/0002-claim-batches-with-a-lease.md)) |
| A batch takes longer than its claim | The dispatcher stops before the next send once the claim has run out, and leaves the rest to whichever relay claims it | Fewer messages per batch, nothing doubled by that check |
| One send takes longer than `ClaimDuration` | The dispatcher can't stop a send in flight. Another relay may send the same message, and the slow send can land after the next message for that key | A duplicate, and possibly A, B, A for one key. Keep transport timeouts well under `ClaimDuration` |
| The relays' clocks disagree | `claimed_until` comes from the claiming relay's clock and is compared with the polling relay's clock. A relay running ahead by more than `ClaimDuration` sees live claims as expired | Duplicates, as with a slow send. Keep the clocks synced; NTP drift is far smaller than 30 seconds |
| The host shuts down mid-send | A cancelled send isn't counted as a failure; the message waits for its claim to run out | The message goes out after the restart, maybe twice |

## The broker and the transport

| What fails | What happens | What you see |
| --- | --- | --- |
| The broker is down or refuses the send | The send throws, the message gets `attempts + 1`, `last_error` and a retry time of 1, 2, 4... seconds (capped at `MaxDelay`). The batch stops there, so later messages for the same key wait behind it | An `OutboxSendFailed` warning (event 1) with the message id, type, attempt and retry time, then `Outbox dispatch failed`; rows with `attempts > 0` and `last_error` set |
| The broker is frozen (accepts the connection, never answers) | Each transport has a time limit (`ConfirmTimeout` on RabbitMQ, `SendTimeout` on Service Bus, Event Grid and Kafka, 10 seconds by default), so the send fails instead of hanging | Same as a refused send. The frozen-broker test pauses RabbitMQ to check this |
| A send timed out but the broker did get the message | Counted as a failure and retried, so the broker gets it twice | A duplicate. Service Bus duplicate detection drops it inside its window; the inbox drops it otherwise |
| RabbitMQ: no queue is bound for the routing key | Mandatory publish: the broker returns it, and that counts as a failed send | Retries and finally a dead letter, instead of a message silently dropped by the exchange |
| RabbitMQ: a publish timed out and the channel is stuck | The transport drops the channel after a timeout and opens a new one on the next send | One failed send, then normal sends. Before this fix the relay stopped retrying until the broker came back |
| Kafka: the topic doesn't exist | Topics aren't created on first send unless `AllowAutoCreateTopics` is set, so the send fails | Retries and finally a dead letter, with the topic in `last_error` |
| Service Bus: an ordering key longer than 128 characters with `OrderingKeyAsSessionId` | The send fails, because a session id can't be that long | Retries and finally a dead letter |
| Event Grid: the event is over 1 MB, or the payload isn't JSON | The send fails, the first with a 413 | Retries and finally a dead letter |
| Event Grid: a subscriber is down | Not the outbox's problem any more: the topic took the event, so it counts as sent. Event Grid retries the delivery for up to 24 hours by default | Nothing here. Give the subscription a dead-letter destination, or the event is dropped when the retries run out |
| A message fails `MaxAttempts` times (10 by default) | `dead_lettered_at` is set and it's never claimed again. Later messages for its key are no longer held behind it | An `OutboxMessageDeadLettered` error (event 2) with the message id and type, and a row with `dead_lettered_at` and `last_error`; the payload is still there to send again by hand ([ADR 3](adr/0003-retries-and-dead-letters-in-the-outbox-table.md)) |

The one to watch is the dead letter with an ordering key. Once it's parked, the next message for the key goes out, so the consumer sees that key's messages with a gap. If the order matters more than progress, raise `MaxAttempts` and alert on `attempts`, or on event 2 in the logs.

## The consumer

| What fails | What happens | What you see |
| --- | --- | --- |
| The same message arrives twice | `HandleOnceAsync` records the id before the handler runs, in the handler's transaction. The second delivery finds it and skips the handler | `false` from `HandleOnceAsync`; ack it anyway |
| Two copies arrive at the same time | The second waits on the first's inbox row until that transaction ends, then skips if it committed or runs if it rolled back | One handler run |
| The handler throws | The handler's writes and the inbox record roll back together, so the redelivery does the work | The broker redelivers |
| The consumer dies after its commit and before the ack | The broker redelivers; the inbox finds the id and the handler doesn't run | A skipped duplicate |
| A message can never be handled (a poison message) | You park it with `ParkAsync` in the consumer's database and ack it, so the messages behind it get through. `ReplayAsync` runs it through the inbox once the handler is fixed ([ADR 6](adr/0006-park-poison-messages-in-the-consumer-database.md)) | Rows in `parked_messages` with the error |
| Two people replay the same parked message | The replay removes the row and runs the handler in one transaction, so one of them runs it and the other finds nothing | One handler run |

## Cleanup

| What fails | What happens | What you see |
| --- | --- | --- |
| A retention delete fails | It's logged and tried again at the next interval. Pending and dead-lettered rows are never deleted | Errors in the log, a table that grows until the next run works |
| An inbox row is deleted and the message turns up again | It's handled a second time, because the record that would have stopped it is gone | A duplicate handler run. Keep `RetainFor` longer than any message can still arrive (14 days by default) |

## Not handled

- The business data and the outbox in different databases. There's no shared transaction, so nothing on this page holds.
- A transport that reports success for a message the broker didn't keep. Each transport only reports a send once the broker has it (confirm, send call returned, all in-sync replicas acked); a custom `IMessageTransport` has to do the same.
- Losing the database itself. The outbox is as durable as the table it lives in.
