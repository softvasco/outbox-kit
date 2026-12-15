# 9. Trace context is stored with the message

Date: 2026-12-15

## Status

Accepted

## Context

The outbox breaks the call chain on purpose. The request that saves an order commits and returns, and the relay sends the message later from a background loop, sometimes on another instance and sometimes minutes later after a broker outage. By then the request's span is long gone, so a span started by the relay has no parent and the consumer's span starts its own trace. In the dashboard that shows up as three unrelated traces for one order.

What I looked at:

- Start the send span with a link to nothing and let people correlate by message id. Cheap, but nobody searches traces by message id.
- Keep `Activity.Current` in memory until the send. Lost on restart, and the relay that sends is often not the process that saved.
- Write the W3C `traceparent` of the saving span into the outbox row, in the same insert.

## Decision

- The outbox table has a nullable `trace_parent` column (55 characters, the length of a version 00 traceparent). `OutboxMessageFactory` fills it from `Activity.Current` when the current id is W3C, so `AdoNetOutbox`, `DbContextOutbox` and the interceptor all get it without a new parameter.
- The relay starts one producer span per send, `send {type}`, with the stored traceparent as its parent. Per send rather than per batch, because each message in a batch belongs to a different request.
- Transports put a `traceparent` header on the wire: an AMQP header on RabbitMQ, a record header on Kafka, an application property on Service Bus. It is the send span's id when something is listening to the `OutboxKit` source, and the stored one otherwise, so the consumer still lands in the request's trace when the relay isn't traced.
- `OutboxTracing.StartProcess` gives consumers a span under that header. It isn't wired into the inbox, because the inbox never sees the broker's message.
- `tracestate` and baggage are not stored. Nothing I use reads them, and they would need a wider column with no fixed length.

## Consequences

- One trace in the dashboard from the HTTP request through the send to the consumer, even when the send happened after a restart. The sample shows it under Aspire.
- Existing tables need the column: `ALTER TABLE outbox_messages ADD trace_parent varchar(55) NULL`. Rows saved before that have no parent and their send spans start a new trace.
- The send span's duration includes marking the row dispatched, which is a few milliseconds of database time on top of the broker call.
- A row written by code outside a span, like a migration script, has a null `trace_parent` and works as before.
