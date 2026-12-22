using System.Data.Common;

namespace OutboxKit.Stores;

/// <summary>Claims batches on SQL Server. Pass <c>SqlClientFactory.Instance.CreateDataSource(connectionString)</c>.</summary>
public sealed class SqlServerOutboxStore(DbDataSource dataSource, OutboxTable table)
    : SqlOutboxStore(dataSource, table, ClaimSql, DeleteDispatchedSql, ListDeadLetteredSql)
{
    private static string ListDeadLetteredSql(string table) => $"""
        SELECT TOP (@limit) {DeadLetterColumns} FROM {table}
        WHERE dead_lettered_at IS NOT NULL
        ORDER BY dead_lettered_at, id
        """;

    // small batches and ROWLOCK keep the engine from escalating to a table lock under the relays.
    // The ids come from a subquery because READPAST only skips locks on what is read: a delete driven by an
    // index on dispatched_at never reads the row itself, so it would wait for whoever holds it.
    private static string DeleteDispatchedSql(string table) => $"""
        DELETE FROM {table} WITH (ROWLOCK, READPAST)
        WHERE id IN (SELECT TOP (@batch_size) id FROM {table} WHERE dispatched_at < @cutoff)
        """;

    // UPDLOCK holds what it reads, READPAST skips rows another relay holds, ROWLOCK avoids page locks
    private static string ClaimSql(string table) => $"""
        WITH batch AS (
            SELECT TOP (@batch_size) id, type, payload, created_at, ordering_key, attempts, trace_parent, claimed_until
            FROM {table} m WITH (UPDLOCK, READPAST, ROWLOCK)
            WHERE dispatched_at IS NULL AND dead_lettered_at IS NULL AND (claimed_until IS NULL OR claimed_until <= @now)
                AND NOT EXISTS ({SqlOutboxStore.EarlierPendingForKey(table)})
            ORDER BY created_at, id)
        UPDATE batch SET claimed_until = @claimed_until
        OUTPUT inserted.id, inserted.type, inserted.payload, inserted.created_at, inserted.ordering_key, inserted.attempts, inserted.trace_parent
        """;
}
