# 12. The Event Grid transport sends CloudEvents and promises no order

Date: 2026-12-30

## Status

Accepted

## Context

Event Grid isn't a queue. A topic takes an event over HTTP and pushes it to every subscription that matches, with its own retries. Three things about it don't fit what the other transports do:

- It takes events in one of two schemas, Event Grid's own or CloudEvents 1.0, and the topic is created for one of them.
- It [doesn't guarantee order](https://learn.microsoft.com/en-us/azure/event-grid/delivery-and-retry). The outbox sends one key's messages in order, and Event Grid can still hand them over in another one.
- Microsoft has no emulator for it, and the rule here is that a transport is tested against its broker.

## Decision

- Send CloudEvents only. It has a place for everything the outbox stores: `id`, `type`, `time`, and extension attributes for the ordering key (`partitionkey`) and `traceparent`. Event Grid's schema has no extension attributes, so those two would have to go inside the payload.
- The payload goes in as JSON, not as a string or base64, so subscriptions can filter on `data.*`. One that isn't JSON fails the send.
- `Subject` is the ordering key unless the app builds its own, because prefix and suffix filters only work on the subject. A path like `eu/orders/42` gives subscribers something to filter on.
- The app registers the `EventGridPublisherClient`, as with Service Bus. The topic address and the credential belong to it.
- The contract tests can skip the order test for a broker that promises none. The package says so instead of trying to hide it.
- The tests run against [AzureEventGridSimulator](https://github.com/pm7y/AzureEventGridSimulator), a community project, pinned to a version. It covers schemas, filters, retries and the size limit. I haven't run the transport against a real topic.

## Consequences

- A consumer that needs one key in order should use Service Bus sessions or Kafka. On Event Grid it can compare the event's `time`, or a version in the payload, and drop what is older than what it has.
- A sent message means the topic has it, not that a subscriber does. Failed deliveries are Event Grid's to retry, for up to 24 hours by default, and it needs a dead-letter destination on the subscription or the event is dropped after that.
- Both sides retry, so duplicates can come from either. The event `id` is the outbox id in both cases, so the inbox handles them the same way.
- The Event Grid tests have their own project. They receive webhooks with ASP.NET Core, and that framework reference stops the crash tests' separate process from finding its assemblies.
