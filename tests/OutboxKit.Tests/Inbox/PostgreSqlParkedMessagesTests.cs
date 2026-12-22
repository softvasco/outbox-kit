using System.Data.Common;
using OutboxKit.Inbox;
using OutboxKit.Tests.Stores;

namespace OutboxKit.Tests.Inbox;

public sealed class PostgreSqlParkedMessagesTests(PostgreSqlServer server) : ParkedMessagesContract, IClassFixture<PostgreSqlServer>
{
    protected override DbDataSource DataSource => server.DataSource;

    protected override IParkedMessages CreateStore(ParkedMessageTable table) => new PostgreSqlParkedMessages(server.DataSource, table);

    protected override string CreateTableSql(string table) => SchemaScript.PostgreSql(ParkedMessageTable.DefaultName, table);
}
