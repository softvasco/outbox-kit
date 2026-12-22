using System.Data.Common;
using Npgsql;
using OutboxKit.Stores;
using Testcontainers.PostgreSql;

namespace OutboxKit.Tests.Stores;

public sealed class PostgreSqlServer : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:18-alpine").Build();

    public NpgsqlDataSource DataSource { get; private set; } = null!;

    public string ConnectionString => _container.GetConnectionString();

    public async ValueTask InitializeAsync()
    {
        await _container.StartAsync();
        DataSource = NpgsqlDataSource.Create(_container.GetConnectionString());
    }

    public async ValueTask DisposeAsync()
    {
        await DataSource.DisposeAsync();
        await _container.DisposeAsync();
    }
}

public sealed class PostgreSqlOutboxStoreTests(PostgreSqlServer server) : OutboxStoreContract, IClassFixture<PostgreSqlServer>
{
    protected override DbDataSource DataSource => server.DataSource;

    protected override SqlOutboxStore CreateStore(OutboxTable table) => new PostgreSqlOutboxStore(server.DataSource, table);

    protected override string CreateTableSql(string table) => SchemaScript.PostgreSql(OutboxTable.DefaultName, table);
}
