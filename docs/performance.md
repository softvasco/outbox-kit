# Performance

## Claiming from a table with history

A relay's claim has to find the oldest pending rows and check each one for an older pending row with the same key. Sent rows stay in the table until retention deletes them, a week by default, so most of the table is rows the claim doesn't want.

One claim of 100 messages, with 200,000 sent rows and 2,000 pending ones over 500 keys. "Without" is the same table with the three outbox indexes from `schema/` dropped.

| | Without | With | |
|---|---:|---:|---:|
| PostgreSQL 18 | 39.0 ms (sd 2.9) | 3.1 ms (sd 0.6) | 12x |
| SQL Server 2022 | 92.7 ms (sd 9.4) | 6.3 ms (sd 1.3) | 15x |

```bash
dotnet run -c Release --project benchmarks/OutboxKit.Benchmarks -- --filter '*ClaimBenchmarks*'
```

Measured on 2026-12-22, AMD Ryzen 7 7840HS, Windows 11, .NET 10.0.16, Docker Desktop, mean of 20 claims after 5 warmups. Other containers were running on the laptop at the time, so read the ratio more than the milliseconds.

Without the indexes both engines read the whole table twice, once for the candidates and once for the key check. With them PostgreSQL walks `outbox_messages_pending` in order and looks up each row's key in `outbox_messages_pending_key`. SQL Server does the same, but only because the key index includes `dispatched_at` and `dead_lettered_at`. Without those two columns it went back to the table for every row to read values the filter already guarantees are null, and in my first try the claim took about 23 ms instead of 6.

## Saving a message with the business transaction

What a message adds to a transaction that was going to commit anyway: open a pooled connection, insert one order, commit, with zero, one or ten messages enqueued through `AdoNetOutbox` before the commit.

| | Order only | One message | Ten messages |
|---|---:|---:|---:|
| PostgreSQL 18, no outbox indexes | 0.96 ms (sd 0.09) | 1.75 ms (sd 0.28) | 5.60 ms (sd 0.10) |
| PostgreSQL 18, with them | 0.89 ms (sd 0.03) | 1.40 ms (sd 0.04) | 5.81 ms (sd 0.24) |
| SQL Server 2022, no outbox indexes | 3.01 ms (sd 0.32) | 3.84 ms (sd 0.44) | 10.79 ms (sd 1.45) |
| SQL Server 2022, with them | 3.07 ms (sd 0.43) | 4.10 ms (sd 0.73) | 9.20 ms (sd 0.33) |

```bash
dotnet run -c Release --project benchmarks/OutboxKit.Benchmarks -- --filter '*EnqueueBenchmarks*'
```

Measured on 2026-12-23, same laptop and versions as above, mean of 20 iterations of 128 transactions after 5 warmups. It is the second of two runs; in the first one SQL Server was slower and noisier, and the conclusions were the same.

A message costs about 0.5 ms on PostgreSQL and 1 ms on SQL Server, and ten cost about ten times that, because each one is its own insert and its own round trip. The three indexes don't show: the difference between the two rows is smaller than the spread, and in both directions. So there is no reason to leave them out to save time on the write side. If you enqueue many messages per transaction, the round trips are what to go after.

## Dispatch throughput

How long one relay takes to send 2,000 messages, by batch size and by how many sent messages it marks in one statement (`MarkBatchSize`). The transport discards every message, so this is the database side only: claiming a batch and marking what was sent. A real broker adds its own time per message.

Each run drains the whole table, so every iteration refills it and there is one warmup run and ten measured runs (`RunStrategy.Monitoring`). Both databases run in Testcontainers on the same laptop, with the indexes from `schema/`: PostgreSQL 18 and SQL Server 2022 with `READ_COMMITTED_SNAPSHOT` on.

```bash
dotnet run -c Release --project benchmarks/OutboxKit.Benchmarks -- --filter '*DispatchBenchmarks*'
```

Measured on 2026-12-26, AMD Ryzen 7 7840HS, Windows 11, .NET 10.0.16, Docker Desktop. Times are the mean of the ten runs.

| Batch size | Marked together | PostgreSQL | msg/s | SQL Server | msg/s |
|-----------:|----------------:|-----------:|------:|-----------:|------:|
| 1          | 1               | 3.26 s (sd 0.07) | 614   | 6.58 s (sd 0.13) | 304    |
| 10         | 1               | 1.51 s (sd 0.04) | 1,324 | 3.40 s (sd 0.06) | 588    |
| 10         | 10              | 0.53 s (sd 0.01) | 3,791 | 0.87 s (sd 0.09) | 2,302  |
| 100        | 1               | 1.36 s (sd 0.08) | 1,476 | 3.11 s (sd 0.14) | 643    |
| 100        | 10              | 0.36 s (sd 0.00) | 5,517 | 0.52 s (sd 0.04) | 3,856  |
| 100        | 100             | 0.27 s (sd 0.01) | 7,544 | 0.22 s (sd 0.01) | 8,929  |
| 500        | 1               | 1.37 s (sd 0.09) | 1,465 | 3.00 s (sd 0.10) | 668    |
| 500        | 500             | 0.26 s (sd 0.01) | 7,788 | 0.12 s (sd 0.01) | 16,393 |

### What the numbers say

A bigger batch on its own stops helping at 10. It only saves claim queries, and each message still costs an `UPDATE` and a round trip. Marking the group together takes those away: at a batch of 100 it is 5 times faster on PostgreSQL and 14 times on SQL Server.

Most of that comes with a small group. Marking 10 at a time already gives 4 times on PostgreSQL and 6 on SQL Server, and a relay that dies resends 10 messages at most instead of 100. That is where I'd start. The default is still 1, for the reasons in [ADR 11](adr/0011-mark-sent-messages-in-groups.md).

Against a real broker the gain is smaller, because the send takes most of the time. If a send takes 5 ms, 2,000 of them take 10 s, and saving one second of updates is about 10%.

The first version of this table (2026-11-13, only a primary key on the table) had two odd results on PostgreSQL: the first runs at a batch of 10 took 15 to 21 s, and a batch of 100 was as slow as one of 1. Neither shows up with the indexes in place. I never confirmed the cause, but a claim query switching plans fits both.

The raw BenchmarkDotNet reports are not committed; run the command above to get them for your own machine.

## The whole path under load

The benchmarks above discard every message. This one doesn't: k6 posts orders to the sample API at a fixed rate, and the relay in the same process sends them to a real RabbitMQ with publisher confirms. The time that matters is how long a message waits in the outbox, from the insert to being marked sent.

Each run lasts 30 seconds, after a warm-up that isn't counted. PostgreSQL 18, one API instance, 500 ordering keys, polling every 500 ms, batches of 100.

| Orders a second | Marked together | Wait, median | Wait, p95 | Unsent at the end |
|---:|---:|---:|---:|---:|
| 300 | 1 | 473 ms | 717 ms | 57 |
| 300 | 10 | 345 ms | 599 ms | 32 |
| 300 | 100 | 379 ms | 666 ms | 8 |
| 600 | 1 | 3.9 s | 7.5 s | 4,423 |
| 600 | 10 | 363 ms | 598 ms | 3 |
| 600 | 100 | 387 ms | 642 ms | 3 |
| 900 | 1 | 8.3 s | 15.6 s | 14,265 |
| 900 | 10 | 605 ms | 741 ms | 12 |
| 900 | 100 | 421 ms | 649 ms | 4 |

```bash
Outbox__MarkBatchSize=1 ./samples/load/run.sh 300 600 900
```

It needs Docker, the .NET SDK and bash. Measured on 2026-12-31, one run of each, on the same laptop as above with everything on it, k6 included. At 900 k6 itself skipped up to 39 orders of 27,000.

Marking one at a time, this relay sends 420 to 450 messages a second. Past that the queue only grows, and nothing on the API side shows it: `POST /orders` stayed at a median of about 2.5 ms in every run. Watch `outbox.messages.oldest_pending.age`, not the response time.

Ten at a time was enough to keep up with 900, and a hundred added little. So the sample now marks ten. While the relay keeps up, most of the wait is the 500 ms poll.

The first runs were without a warm-up, and there ten at a time fell behind at 900 when that was the first rate. A relay that has just started is slower than these numbers.

I also gave the sample the pending indexes from `schema/`. On a table that starts empty they made no difference I could tell from noise: at 600 a second, marking one at a time, it sent 432 a second without them and 401 and 445 with. They are for a table with history, as in the first section.
