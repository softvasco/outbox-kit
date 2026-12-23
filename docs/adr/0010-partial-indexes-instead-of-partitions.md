# 10. Partial indexes on the outbox, no partitions

Date: 2026-12-22

## Status

Accepted

## Context

The outbox table is two tables in one. A few pending rows are read all the time, and a week of sent rows is only there until retention deletes them. The claim query has to find the first group without paying for the second. Until now the docs described the columns and left the indexes to whoever created the table, so most tables would have had only the primary key, and every poll scanned all of it twice.

Options:

- Partition by day and drop old partitions instead of deleting rows.
- Move sent rows to a history table.
- Index only the pending rows.

## Decision

- Two partial indexes (filtered indexes on SQL Server) over pending rows: `(created_at, id)`, the order the claim reads in, and `(ordering_key, created_at, id)` for the check that no older message has the same key. A row leaves both when it is sent or dead-lettered, so their size follows the backlog, not the history.
- One on `dispatched_at` over sent rows, for the retention delete.
- On SQL Server the key index includes `dispatched_at` and `dead_lettered_at`. The filter says both are null, but the engine still reads them from the table unless the index has them.
- `schema/` has a script per engine, and `AddOutboxMessages` maps the same three indexes. A test creates a table each way on both engines and compares the indexes in the catalog.
- No partitions. The partition column would have to be part of the primary key, every `UPDATE ... WHERE id = @id` would then need it too, and someone has to create tomorrow's partition. With the pending rows in their own indexes, the claim no longer cares how many sent rows there are.

## Consequences

- A claim of 100 with 200,000 sent rows in the table went from 39 to 3 ms on PostgreSQL and from 93 to 6 ms on SQL Server ([performance.md](../performance.md)).
- Every message writes to more indexes: two on insert, and all three when it is marked sent. On an insert that turned out too small to measure: with and without them, one message takes the same time within the spread of the runs (2026-12-23, [performance.md](../performance.md)).
- On SQL Server, filtered indexes need `QUOTED_IDENTIFIER ON` in every session that writes to the table. SqlClient sets it; `sqlcmd` and old stored procedures may not.
- The retention delete on SQL Server had to change. Once an index on `dispatched_at` drove it, `READPAST` no longer skipped a row another transaction held: it only skips locks on what the query reads, and the delete went from the index entry straight to the locked row. It now picks the ids first and reads the rows by key.
- If a table ever gets so big that deleting sent rows in batches can't keep up, partitions are worth another look.
