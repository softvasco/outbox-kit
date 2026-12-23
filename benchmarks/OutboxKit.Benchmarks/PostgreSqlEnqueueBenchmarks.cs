using System.Data.Common;
using Npgsql;
using OutboxKit.Tests;
using Testcontainers.PostgreSql;

namespace OutboxKit.Benchmarks;

public class PostgreSqlEnqueueBenchmarks : EnqueueBenchmarks
{
    private PostgreSqlContainer _container = null!;
    private NpgsqlDataSource _dataSource = null!;

    protected override string CreateOrdersSql =>
        "CREATE TABLE orders (id uuid PRIMARY KEY, customer varchar(100) NOT NULL, total numeric(19, 4) NOT NULL)";

    protected override async Task<DbDataSource> StartAsync()
    {
        _container = new PostgreSqlBuilder("postgres:18-alpine").Build();
        await _container.StartAsync();
        _dataSource = NpgsqlDataSource.Create(_container.GetConnectionString());
        return _dataSource;
    }

    protected override async Task StopAsync()
    {
        await _dataSource.DisposeAsync();
        await _container.DisposeAsync();
    }

    protected override string CreateTableSql(string table) => SchemaScript.PostgreSql(OutboxTable.DefaultName, table);

    protected override string DropIndexSql(string index, string table) => $"DROP INDEX {index}";
}
