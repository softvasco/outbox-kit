using System.Data.Common;
using BenchmarkDotNet.Attributes;

namespace OutboxKit.Benchmarks;

// one business insert and its commit, alone and with a message in the same transaction
[SimpleJob(warmupCount: 5, iterationCount: 20, invocationCount: 128)]
public abstract class EnqueueBenchmarks
{
    private sealed record OrderPlaced(Guid OrderId, string Customer, decimal Total);

    private readonly OutboxTable _table = new();
    private DbDataSource _dataSource = null!;
    private AdoNetOutbox _outbox = null!;

    [Params(false, true)]
    public bool Indexes { get; set; }

    [GlobalSetup]
    public async Task CreateTables()
    {
        _dataSource = await StartAsync();
        await Execute(CreateTableSql(_table.Name));
        await Execute(CreateOrdersSql);
        if (!Indexes)
        {
            foreach (var index in new[] { "pending", "pending_key", "dispatched" })
            {
                await Execute(DropIndexSql($"{_table.Name}_{index}", _table.Name));
            }
        }

        var registry = new MessageTypeRegistry([MessageTypeRegistration.For<OrderPlaced>("orders.placed")]);
        _outbox = new AdoNetOutbox(new OutboxMessageFactory(registry, new JsonMessageSerializer(), TimeProvider.System), _table);
    }

    [GlobalCleanup]
    public Task StopDatabase() => StopAsync();

    [Benchmark(Baseline = true)]
    public Task Order() => PlaceOrder(messages: 0);

    [Benchmark]
    public Task OrderAndMessage() => PlaceOrder(messages: 1);

    [Benchmark]
    public Task OrderAndTenMessages() => PlaceOrder(messages: 10);

    protected abstract string CreateOrdersSql { get; }

    protected abstract Task<DbDataSource> StartAsync();

    protected abstract Task StopAsync();

    protected abstract string CreateTableSql(string table);

    protected abstract string DropIndexSql(string index, string table);

    private async Task PlaceOrder(int messages)
    {
        var order = new OrderPlaced(Guid.CreateVersion7(), "customer-42", 129.90m);
        await using var connection = await _dataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await using var insert = connection.CreateCommand();
        insert.Transaction = transaction;
        insert.CommandText = "INSERT INTO orders (id, customer, total) VALUES (@id, @customer, @total)";
        Add(insert, "@id", order.OrderId);
        Add(insert, "@customer", order.Customer);
        Add(insert, "@total", order.Total);
        await insert.ExecuteNonQueryAsync();

        for (var i = 0; i < messages; i++)
        {
            await _outbox.EnqueueAsync(order, transaction, order.OrderId.ToString());
        }

        await transaction.CommitAsync();
    }

    private static void Add(DbCommand command, string name, object value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value;
        command.Parameters.Add(parameter);
    }

    private async Task Execute(string sql)
    {
        await using var command = _dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }
}
