using System.Data.Common;
using Npgsql;
using OutboxKit.Stores;
using OutboxKit.Tests;
using Testcontainers.PostgreSql;

namespace OutboxKit.Benchmarks;

public class PostgreSqlClaimBenchmarks : ClaimBenchmarks
{
    private PostgreSqlContainer _container = null!;
    private NpgsqlDataSource _dataSource = null!;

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

    protected override IOutboxStore CreateStore(DbDataSource dataSource, OutboxTable table) =>
        new PostgreSqlOutboxStore(dataSource, table);

    protected override string CreateTableSql(string table) => SchemaScript.PostgreSql(OutboxTable.DefaultName, table);

    protected override string DropIndexSql(string index, string table) => $"DROP INDEX {index}";

    protected override string FillSql(string table) => $"""
        INSERT INTO {table} (id, type, payload, created_at, ordering_key, dispatched_at)
        SELECT uuidv7(), 'payment.accepted', repeat('x', 300), now() - interval '7 days' + n * interval '1 second',
            'account-' || n % {Keys}, CASE WHEN n <= {Sent} THEN now() END
        FROM generate_series(1, {Sent + Pending}) n;
        ANALYZE {table};
        """;
}
