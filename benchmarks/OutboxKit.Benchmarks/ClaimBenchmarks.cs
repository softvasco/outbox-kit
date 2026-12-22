using System.Data.Common;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Engines;
using OutboxKit.Stores;

namespace OutboxKit.Benchmarks;

// one claim of 100 from a table that still holds a week of sent rows, which is where a relay without indexes slows down
[SimpleJob(RunStrategy.Monitoring, warmupCount: 5, iterationCount: 20)]
public abstract class ClaimBenchmarks
{
    protected const int Sent = 200_000;
    protected const int Pending = 2_000;
    protected const int Keys = 500;
    private const int BatchSize = 100;

    private readonly OutboxTable _table = new();
    private DbDataSource _dataSource = null!;
    private IOutboxStore _store = null!;

    [Params(false, true)]
    public bool Indexes { get; set; }

    [GlobalSetup]
    public async Task FillTable()
    {
        _dataSource = await StartAsync();
        await Execute(CreateTableSql(_table.Name));
        if (!Indexes)
        {
            foreach (var index in new[] { "pending", "pending_key", "dispatched" })
            {
                await Execute(DropIndexSql($"{_table.Name}_{index}", _table.Name));
            }
        }

        await Execute(FillSql(_table.Name));
        _store = CreateStore(_dataSource, _table);
    }

    [GlobalCleanup]
    public Task StopDatabase() => StopAsync();

    [IterationSetup]
    public void ReleaseClaims() =>
        Execute($"UPDATE {_table.Name} SET claimed_until = NULL WHERE claimed_until IS NOT NULL").GetAwaiter().GetResult();

    [Benchmark]
    public async Task<int> Claim()
    {
        var now = DateTimeOffset.UtcNow;
        var batch = await _store.ClaimAsync(BatchSize, now, now.AddSeconds(30), CancellationToken.None);
        return batch.Count == BatchSize ? batch.Count : throw new InvalidOperationException($"Claimed {batch.Count}.");
    }

    protected abstract Task<DbDataSource> StartAsync();

    protected abstract Task StopAsync();

    protected abstract IOutboxStore CreateStore(DbDataSource dataSource, OutboxTable table);

    protected abstract string CreateTableSql(string table);

    protected abstract string DropIndexSql(string index, string table);

    // the first Sent rows are dispatched, the rest are pending over Keys ordering keys
    protected abstract string FillSql(string table);

    private async Task Execute(string sql)
    {
        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = 120;
        await command.ExecuteNonQueryAsync();
    }
}
