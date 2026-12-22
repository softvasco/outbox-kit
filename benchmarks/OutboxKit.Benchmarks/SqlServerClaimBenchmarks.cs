using System.Data.Common;
using Microsoft.Data.SqlClient;
using OutboxKit.Stores;
using OutboxKit.Tests;
using Testcontainers.MsSql;

namespace OutboxKit.Benchmarks;

public class SqlServerClaimBenchmarks : ClaimBenchmarks
{
    private MsSqlContainer _container = null!;
    private DbDataSource _dataSource = null!;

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

    protected override IOutboxStore CreateStore(DbDataSource dataSource, OutboxTable table) =>
        new SqlServerOutboxStore(dataSource, table);

    protected override string CreateTableSql(string table) => SchemaScript.SqlServer(OutboxTable.DefaultName, table);

    protected override string DropIndexSql(string index, string table) => $"DROP INDEX {index} ON {table}";

    protected override string FillSql(string table) => $"""
        INSERT INTO {table} (id, type, payload, created_at, ordering_key, dispatched_at)
        SELECT newid(), 'payment.accepted', replicate(N'x', 300), dateadd(second, value, dateadd(day, -7, sysdatetimeoffset())),
            concat('account-', value % {Keys}), CASE WHEN value <= {Sent} THEN sysdatetimeoffset() END
        FROM generate_series(1, {Sent + Pending});
        UPDATE STATISTICS {table};
        """;
}
