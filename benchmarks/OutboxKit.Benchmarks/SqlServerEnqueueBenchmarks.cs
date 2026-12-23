using System.Data.Common;
using Microsoft.Data.SqlClient;
using OutboxKit.Tests;
using Testcontainers.MsSql;

namespace OutboxKit.Benchmarks;

public class SqlServerEnqueueBenchmarks : EnqueueBenchmarks
{
    private MsSqlContainer _container = null!;
    private DbDataSource _dataSource = null!;

    protected override string CreateOrdersSql =>
        "CREATE TABLE orders (id uniqueidentifier PRIMARY KEY, customer nvarchar(100) NOT NULL, total decimal(19, 4) NOT NULL)";

    protected override async Task<DbDataSource> StartAsync()
    {
        _container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest").Build();
        await _container.StartAsync();
        _dataSource = SqlClientFactory.Instance.CreateDataSource(_container.GetConnectionString());
        return _dataSource;
    }

    protected override async Task StopAsync()
    {
        await _dataSource.DisposeAsync();
        await _container.DisposeAsync();
    }

    protected override string CreateTableSql(string table) => SchemaScript.SqlServer(OutboxTable.DefaultName, table);

    protected override string DropIndexSql(string index, string table) => $"DROP INDEX {index} ON {table}";
}
