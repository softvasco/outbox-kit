using System.Data.Common;
using OutboxKit.Inbox;
using OutboxKit.Tests.Stores;

namespace OutboxKit.Tests.Inbox;

public sealed class SqlServerParkedMessagesTests(SqlServer server) : ParkedMessagesContract, IClassFixture<SqlServer>
{
    protected override DbDataSource DataSource => server.DataSource;

    protected override IParkedMessages CreateStore(ParkedMessageTable table) => new SqlServerParkedMessages(server.DataSource, table);

    protected override string CreateTableSql(string table) => SchemaScript.SqlServer(ParkedMessageTable.DefaultName, table);
}
