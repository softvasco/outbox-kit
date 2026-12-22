using System.Data.Common;
using OutboxKit.Inbox;
using OutboxKit.Tests.Stores;

namespace OutboxKit.Tests.Inbox;

public sealed class PostgreSqlInboxTests(PostgreSqlServer server) : InboxContract, IClassFixture<PostgreSqlServer>
{
    protected override DbDataSource DataSource => server.DataSource;

    protected override IInbox CreateInbox(InboxTable table, TimeProvider clock) => new PostgreSqlInbox(table, clock);

    protected override IInboxRetentionStore CreateRetentionStore(InboxTable table) =>
        new PostgreSqlInboxRetentionStore(server.DataSource, table);

    protected override string CreateTableSql(string table) => SchemaScript.PostgreSql(InboxTable.DefaultName, table);
}
