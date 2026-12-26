# 11. Mark sent messages in groups, off by default

Date: 2026-12-26

## Status

Accepted

## Context

The dispatcher marks each message right after its send. That is one round trip per message, and past a batch size of 10 it is most of the time a relay spends on the database.

Marking a whole group with one statement removes those round trips. What it costs is in the crash: a relay that dies between the sends and the mark leaves the whole group pending, and all of it goes out again.

## Decision

- `MarkBatchSize` says how many sent messages are marked together. The default is 1, so upgrading changes nothing. A consumer without an inbox may be fine with one rare duplicate and not with a hundred.
- The group is marked early when there is a reason to stop: a failed send, a shutdown, or a claim that ran out. Only a process that dies, or a mark that fails, resends more than before.
- Marks don't take the caller's cancellation token any more. The broker already has the message, so a shutdown is a reason to finish the mark, not to skip it.
- Order per key doesn't change. A claim takes at most one message per key ([ADR 4](0004-ordering-per-key-in-the-claim-query.md)), so a group never holds two of them, and the next one for a key can't be claimed before the group is marked.
- The ids travel as one parameter, an array on PostgreSQL and a JSON list on SQL Server, so there is one plan whatever the size and no limit of 2,100 parameters. On SQL Server a join hint keeps the update on key lookups: a scan would wait for rows other relays hold.
- `IOutboxStore` gets the new method with a default that marks one by one, so stores written elsewhere still compile and work.

## Consequences

- With 100 messages marked together, draining 2,000 went from 1.36 to 0.27 s on PostgreSQL and from 3.11 to 0.22 s on SQL Server, with a transport that does nothing ([performance.md](../performance.md)).
- `dispatched_at` is the same for the whole group, the time of its last send. The latency metric still uses each message's own time.
- The first message of a group waits longer for its mark. Keep `ClaimDuration` above the time a full group takes to send.
