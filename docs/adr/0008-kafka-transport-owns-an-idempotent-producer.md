# 8. The Kafka transport owns an idempotent producer

Date: 2026-12-07

## Status

Accepted

## Context

The RabbitMQ and Service Bus transports take a connection or client the app already has, so one connection serves the relay and the consumers. Kafka works differently: the delivery guarantees live in the producer's config, not in each send. `enable.idempotence` decides whether the producer's own retries can write a record twice or reorder it behind the next one, and `acks` decides whether a send counts once the leader has it or once every in-sync replica does.

An `IProducer` built somewhere else doesn't expose its config, so the transport can't check either setting. A producer with idempotence off would pass every test on a healthy broker and only show duplicates and reordering after a leader change.

The options I looked at:

- Take the app's `IProducer` and document the settings it needs. Same shape as the other transports, but nothing stops a wrong config.
- Take the app's `IProducer` and read its settings through the native handle. Possible, but it ties the transport to librdkafka internals.
- Take a `ProducerConfig` and build the producer inside the transport, forcing the settings that matter.

## Decision

- `KafkaTransportOptions.Producer` is a `ProducerConfig` for connection and client settings (bootstrap servers, SASL, TLS, compression). The transport copies it and overrides `EnableIdempotence = true`, `Acks = All` and `MessageTimeoutMs = SendTimeout`.
- `AllowAutoCreateTopics` defaults to false unless the app sets it, so a typo in a topic name fails the send instead of creating a topic no consumer reads.
- The ordering key is the record key. Kafka's default partitioner hashes the key, so one key stays on one partition and keeps its order. Messages without a key have a null key and may go to any partition.
- The outbox id, the registered type, the content type and the creation time go in headers (`outbox-message-id`, `outbox-type`, `content-type`, `outbox-created-at`), and the record timestamp is the creation time.
- `Topic` is required. A message type like `orders.placed` happens to be a legal topic name, but most apps route several types to one topic, so there's no default.

## Consequences

- The app can't share the relay's producer with its own code. That's one more connection per relay instance, which is cheap next to a wrong guarantee.
- Idempotence covers the producer's own retries within one session. A relay that crashes after the broker wrote the record but before it marked the message dispatched still sends it again, as with every transport, so consumers keep the inbox or a natural idempotency key.
- Disposing the transport flushes what's in flight for up to `SendTimeout` before closing.
- Adding the message id as the record key, to let a compacted topic drop resends, isn't possible without giving up per-key ordering, so it stays out.
