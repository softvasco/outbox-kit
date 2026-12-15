using Npgsql;

namespace OutboxKit.Sample.Billing;

internal static class Schema
{
    // a sample shortcut: a real service would ship these as migrations
    public static async Task CreateAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            CREATE TABLE IF NOT EXISTS invoices (
                order_id uuid PRIMARY KEY, customer varchar(200) NOT NULL, amount numeric(18, 2) NOT NULL,
                currency char(3) NOT NULL, issued_at timestamptz NOT NULL);
            CREATE TABLE IF NOT EXISTS inbox_messages (
                message_id varchar(256) NOT NULL, consumer varchar(256) NOT NULL, handled_at timestamptz NOT NULL,
                PRIMARY KEY (message_id, consumer));
            """);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
