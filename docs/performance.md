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

How long one relay takes to send 2,000 messages, by batch size. The transport discards every message, so this is the database side only: claiming a batch, then marking each message dispatched after its send. A real broker adds its own time per message.

Each run drains the whole table, so every iteration refills it and there is one warmup run and ten measured runs (`RunStrategy.Monitoring`). Both databases run in Testcontainers on the same laptop: PostgreSQL 18 and SQL Server 2022 with `READ_COMMITTED_SNAPSHOT` on.

```bash
dotnet run -c Release --project benchmarks/OutboxKit.Benchmarks -- --filter '*'
```

Measured on 2026-11-13, before the tables had any index besides the primary key, AMD Ryzen 7 7840HS, Windows 11, .NET 10.0.15, Docker Desktop. Times are the median of the ten runs.

| Batch size | PostgreSQL | msg/s | SQL Server | msg/s |
|-----------:|-----------:|------:|-----------:|------:|
| 1          | 3.42 s     | 584   | 11.09 s    | 180   |
| 10         | 1.49 s     | 1,344 | 3.85 s     | 519   |
| 100        | 3.29 s     | 608   | 3.62 s     | 552   |
| 500        | 1.74 s     | 1,151 | 2.91 s     | 686   |

### What the numbers say

On SQL Server, going from 1 to 10 is three times faster and the gains stop there. A batch only saves the claim query. Every message still costs its own `UPDATE` to mark it dispatched, and that round trip is most of what is left at 10 and above. Marking a batch in one statement is the obvious next step; it changes what a crash in the middle of a batch resends, so it needs its own tests first.

PostgreSQL doesn't get faster in a straight line: 10 and 500 are the fastest and 100 is as slow as 1. I haven't found why yet. The first two runs at batch size 10 took 21 s and 15 s, and the other eight about 1.5 s, in this run and in an earlier one, which looks like the claim query's plan changing after the first few executions. Until that is explained, take the PostgreSQL column as one measurement on one machine, not a rule for picking a batch size.

The raw BenchmarkDotNet reports are not committed; run the command above to get them for your own machine.
