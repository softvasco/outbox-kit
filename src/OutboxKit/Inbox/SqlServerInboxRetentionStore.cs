using System.Data.Common;

namespace OutboxKit.Inbox;

/// <summary>Deletes old inbox rows on SQL Server.</summary>
public sealed class SqlServerInboxRetentionStore(DbDataSource dataSource, InboxTable table)
    : SqlInboxRetentionStore(dataSource, table, DeleteHandledSql)
{
    // small batches and ROWLOCK keep it from escalating to a table lock while consumers insert; the join
    // makes it read each row through the key, which is where READPAST can see that another transaction holds it
    private static string DeleteHandledSql(string table) => $"""
        DELETE handled FROM {table} handled WITH (ROWLOCK, READPAST)
        JOIN (SELECT TOP (@batch_size) message_id, consumer FROM {table} WHERE handled_at < @cutoff) old
            ON old.message_id = handled.message_id AND old.consumer = handled.consumer
        """;
}
