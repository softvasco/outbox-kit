using Npgsql;

namespace OutboxKit.Sample.OrdersApi;

internal static class Schema
{
    // a sample shortcut: a real service would ship these as migrations
    public static async Task CreateAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            CREATE TABLE IF NOT EXISTS orders (
                id uuid PRIMARY KEY, customer varchar(200) NOT NULL, amount numeric(18, 2) NOT NULL,
                currency char(3) NOT NULL, placed_at timestamptz NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox_messages (
                id uuid PRIMARY KEY, type varchar(256) NOT NULL, payload text NOT NULL, created_at timestamptz NOT NULL,
                ordering_key varchar(256), trace_parent varchar(55), claimed_until timestamptz, dispatched_at timestamptz,
                attempts int NOT NULL DEFAULT 0, dead_lettered_at timestamptz, last_error text);
            CREATE INDEX IF NOT EXISTS outbox_messages_pending ON outbox_messages (created_at, id)
                WHERE dispatched_at IS NULL AND dead_lettered_at IS NULL;
            CREATE INDEX IF NOT EXISTS outbox_messages_pending_key ON outbox_messages (ordering_key, created_at, id)
                WHERE dispatched_at IS NULL AND dead_lettered_at IS NULL;
            """);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
