using System.Collections.Concurrent;
using System.Data.Common;
using Microsoft.Extensions.Time.Testing;
using OutboxKit.Stores;

namespace OutboxKit.Tests.Stores;

/// <summary>What every database store must do; each engine runs these against a real server.</summary>
public abstract partial class OutboxStoreContract : IAsyncLifetime
{
    private static readonly DateTimeOffset Now = new(2026, 11, 7, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Claim = TimeSpan.FromSeconds(30);

    private readonly OutboxTable _table = new($"outbox_{Guid.NewGuid():N}");
    private SqlOutboxStore _store = null!;

    protected static CancellationToken Token => TestContext.Current.CancellationToken;

    protected abstract DbDataSource DataSource { get; }

    public async ValueTask InitializeAsync()
    {
        await using var create = DataSource.CreateCommand(CreateTableSql(_table.Name));
        await create.ExecuteNonQueryAsync(Token);
        _store = CreateStore(_table);
    }

    public async ValueTask DisposeAsync()
    {
        await using var drop = DataSource.CreateCommand($"DROP TABLE {_table.Name}");
        await drop.ExecuteNonQueryAsync(CancellationToken.None);
        GC.SuppressFinalize(this);
    }

    [Fact]
    public async Task The_oldest_messages_are_claimed_first_up_to_the_batch_size()
    {
        var newest = await Insert(Now.AddMinutes(-1));
        var oldest = await Insert(Now.AddMinutes(-3));
        var middle = await Insert(Now.AddMinutes(-2));

        var batch = await _store.ClaimAsync(2, Now, Now + Claim, Token);

        Assert.Equal([oldest, middle], batch.Select(m => m.Id));
        Assert.Equal([newest], (await _store.ClaimAsync(10, Now, Now + Claim, Token)).Select(m => m.Id));
    }

    [Fact]
    public async Task A_claimed_message_comes_back_only_once_its_claim_runs_out()
    {
        var id = await Insert(Now);
        await _store.ClaimAsync(10, Now, Now + Claim, Token);

        var whileClaimed = await _store.ClaimAsync(10, Now + Claim - TimeSpan.FromSeconds(1), Now + (Claim * 2), Token);
        var afterwards = await _store.ClaimAsync(10, Now + Claim, Now + (Claim * 2), Token);

        Assert.Empty(whileClaimed);
        Assert.Equal([id], afterwards.Select(m => m.Id));
    }

    [Fact]
    public async Task A_dispatched_message_is_never_claimed_again()
    {
        await Insert(Now);
        var message = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));

        await _store.MarkDispatchedAsync(message, Now, Token);

        Assert.Empty(await _store.ClaimAsync(10, Now.AddDays(1), Now.AddDays(1) + Claim, Token));
    }

    [Fact]
    public async Task Messages_marked_together_are_gone_and_the_others_stay_claimed()
    {
        var first = await Insert(Now.AddMinutes(-3));
        var second = await Insert(Now.AddMinutes(-2));
        var unsent = await Insert(Now.AddMinutes(-1));
        var batch = await _store.ClaimAsync(10, Now, Now + Claim, Token);

        await _store.MarkDispatchedAsync([.. batch.Where(m => m.Id == first || m.Id == second)], Now, Token);

        Assert.Empty(await _store.ClaimAsync(10, Now, Now + Claim, Token));
        Assert.Equal([unsent], (await _store.ClaimAsync(10, Now + Claim, Now + (Claim * 2), Token)).Select(m => m.Id));
    }

    [Fact]
    public async Task Marking_no_messages_changes_nothing()
    {
        await Insert(Now);

        await _store.MarkDispatchedAsync([], Now, Token);

        Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));
    }

    [Fact]
    public async Task Marking_messages_together_does_not_wait_for_a_row_someone_else_holds()
    {
        var held = await Insert(Now.AddMinutes(-1));
        for (var i = 0; i < 20; i++)
        {
            await Insert(Now);
        }

        var batch = await _store.ClaimAsync(100, Now, Now + Claim, Token);
        await using var connection = await DataSource.OpenConnectionAsync(Token);
        await using var transaction = await connection.BeginTransactionAsync(Token);
        await using var hold = connection.CreateCommand();
        hold.Transaction = transaction;
        hold.CommandText = $"UPDATE {_table.Name} SET payload = payload WHERE id = @id";
        Parameter(hold, "@id", held);
        await hold.ExecuteNonQueryAsync(Token);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        await _store.MarkDispatchedAsync([.. batch.Where(m => m.Id != held)], Now, timeout.Token);
        await transaction.RollbackAsync(Token);

        Assert.Equal(1, (await _store.ReadBacklogAsync(Token)).Pending);
    }

    [Fact]
    public async Task A_failed_message_waits_for_its_retry_time_and_comes_back_with_the_attempt_counted()
    {
        await Insert(Now);
        var message = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));
        var retryAt = Now.AddMinutes(1);

        await _store.MarkFailedAsync(message, retryAt, "broker unavailable", Token);

        Assert.Empty(await _store.ClaimAsync(10, retryAt.AddSeconds(-1), retryAt + Claim, Token));
        var retried = Assert.Single(await _store.ClaimAsync(10, retryAt, retryAt + Claim, Token));
        Assert.Equal(1, retried.Attempts);
        Assert.Equal("broker unavailable", await LastError(message.Id));
    }

    [Fact]
    public async Task A_dead_lettered_message_is_never_claimed_again_and_keeps_why()
    {
        await Insert(Now);
        var message = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));

        await _store.MarkDeadLetteredAsync(message, Now, "payload rejected", Token);

        Assert.Empty(await _store.ClaimAsync(10, Now.AddDays(1), Now.AddDays(1) + Claim, Token));
        Assert.Equal("payload rejected", await LastError(message.Id));
    }

    [Fact]
    public async Task Only_the_oldest_pending_message_for_each_key_is_claimed()
    {
        var firstA = await Insert(Now.AddMinutes(-4), "a");
        await Insert(Now.AddMinutes(-3), "a");
        var firstB = await Insert(Now.AddMinutes(-2), "b");
        var noKey = await Insert(Now.AddMinutes(-1));
        var otherNoKey = await Insert(Now);

        var batch = await _store.ClaimAsync(10, Now, Now + Claim, Token);

        Assert.Equal([firstA, firstB, noKey, otherNoKey], batch.Select(m => m.Id));
    }

    [Fact]
    public async Task The_next_message_for_a_key_waits_until_the_one_before_is_dispatched()
    {
        await Insert(Now.AddMinutes(-2), "a");
        var second = await Insert(Now.AddMinutes(-1), "a");
        var first = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));

        var whileFirstIsOut = await _store.ClaimAsync(10, Now + Claim, Now + (Claim * 2), Token);
        await _store.MarkDispatchedAsync(first, Now, Token);
        var afterwards = await _store.ClaimAsync(10, Now, Now + Claim, Token);

        Assert.Equal([first.Id], whileFirstIsOut.Select(m => m.Id));
        Assert.Equal([second], afterwards.Select(m => m.Id));
    }

    [Fact]
    public async Task A_message_waiting_to_retry_holds_back_its_key_but_no_other()
    {
        await Insert(Now.AddMinutes(-3), "a");
        await Insert(Now.AddMinutes(-2), "a");
        var otherKey = await Insert(Now.AddMinutes(-1), "b");
        var failed = (await _store.ClaimAsync(1, Now, Now + Claim, Token))[0];

        await _store.MarkFailedAsync(failed, Now.AddMinutes(5), "broker unavailable", Token);

        Assert.Equal([otherKey], (await _store.ClaimAsync(10, Now, Now + Claim, Token)).Select(m => m.Id));
    }

    [Fact]
    public async Task A_dead_letter_stops_holding_back_its_key()
    {
        await Insert(Now.AddMinutes(-2), "a");
        var second = await Insert(Now.AddMinutes(-1), "a");
        var parked = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));

        await _store.MarkDeadLetteredAsync(parked, Now, "payload rejected", Token);

        Assert.Equal([second], (await _store.ClaimAsync(10, Now, Now + Claim, Token)).Select(m => m.Id));
    }

    [Fact]
    public async Task Messages_created_for_one_key_within_the_same_instant_go_out_in_the_order_they_were_created()
    {
        // a frozen clock is the worst case of a burst inside one append: every message gets the same reading
        var factory = new OutboxMessageFactory(
            new MessageTypeRegistry([MessageTypeRegistration.For<string>("orders.placed")]),
            new JsonMessageSerializer(),
            new FakeTimeProvider(Now));
        var created = Enumerable.Range(0, 30).Select(i => factory.Create($"step {i}", "order-1")).ToList();
        foreach (var message in created)
        {
            await Insert(message);
        }

        var sent = new List<Guid>();
        IReadOnlyList<OutboxMessage> batch;
        while ((batch = await _store.ClaimAsync(10, Now, Now + Claim, Token)).Count > 0)
        {
            foreach (var message in batch)
            {
                sent.Add(message.Id);
                await _store.MarkDispatchedAsync(message, Now, Token);
            }
        }

        Assert.Equal(created.Select(m => m.Id), sent);
    }

    [Fact]
    public async Task Relays_working_at_the_same_time_send_each_key_in_order()
    {
        const int Keys = 6;
        const int PerKey = 20;
        var expected = new Dictionary<string, List<Guid>>();
        for (var i = 0; i < PerKey; i++)
        {
            for (var k = 0; k < Keys; k++)
            {
                var key = $"key-{k}";
                var id = await Insert(Now.AddMinutes(-PerKey).AddSeconds(i).AddMilliseconds(k), key);
                (expected.TryGetValue(key, out var ids) ? ids : expected[key] = []).Add(id);
            }
        }

        var sent = new ConcurrentQueue<OutboxMessage>();
        var relays = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            IReadOnlyList<OutboxMessage> batch;
            while ((batch = await _store.ClaimAsync(3, Now, Now + Claim, Token)).Count > 0)
            {
                foreach (var message in batch)
                {
                    sent.Enqueue(message);
                    await _store.MarkDispatchedAsync(message, Now, Token);
                }
            }
        }));
        await Task.WhenAll(relays);

        Assert.Equal(Keys * PerKey, sent.Count);
        foreach (var (key, ids) in expected)
        {
            Assert.Equal(ids, sent.Where(m => m.OrderingKey == key).Select(m => m.Id));
        }
    }

    [Fact]
    public async Task The_backlog_is_empty_on_an_empty_table()
    {
        Assert.Equal(new OutboxBacklogSnapshot(0, null), await _store.ReadBacklogAsync(Token));
    }

    [Fact]
    public async Task The_backlog_counts_claimed_and_retrying_messages_but_not_sent_or_dead_lettered_ones()
    {
        await Insert(Now.AddMinutes(-5));
        var sent = await Insert(Now.AddMinutes(-9));
        var parked = await Insert(Now.AddMinutes(-8));
        var retrying = await Insert(Now.AddMinutes(-3));
        await Insert(Now);
        var claimed = await _store.ClaimAsync(10, Now, Now + Claim, Token);
        await _store.MarkDispatchedAsync(claimed.Single(m => m.Id == sent), Now, Token);
        await _store.MarkDeadLetteredAsync(claimed.Single(m => m.Id == parked), Now, "gone", Token);
        await _store.MarkFailedAsync(claimed.Single(m => m.Id == retrying), Now.AddMinutes(1), "later", Token);

        Assert.Equal(new OutboxBacklogSnapshot(3, Now.AddMinutes(-5)), await _store.ReadBacklogAsync(Token));
    }

    [Fact]
    public async Task The_message_comes_back_as_it_was_saved()
    {
        var saved = new OutboxMessage(
            Guid.CreateVersion7(), "orders.placed", """{"id":42}""", Now, "order-42",
            traceParent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
        await Insert(saved);

        var claimed = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));

        Assert.Equivalent(saved, claimed);
    }

    [Fact]
    public async Task Relays_claiming_at_the_same_time_never_get_the_same_message()
    {
        const int Messages = 300;
        for (var i = 0; i < Messages; i++)
        {
            await Insert(Now.AddMilliseconds(-i));
        }

        var claimed = new ConcurrentBag<Guid>();
        var relays = Enumerable.Range(0, 8).Select(_ => Task.Run(async () =>
        {
            IReadOnlyList<OutboxMessage> batch;
            while ((batch = await _store.ClaimAsync(7, Now, Now + Claim, Token)).Count > 0)
            {
                foreach (var message in batch)
                {
                    claimed.Add(message.Id);
                }
            }
        }));
        await Task.WhenAll(relays);

        Assert.Equal(Messages, claimed.Count);
        Assert.Equal(Messages, claimed.Distinct().Count());
    }

    [Fact]
    public async Task A_row_another_transaction_holds_is_skipped_rather_than_waited_for()
    {
        var held = await Insert(Now.AddMinutes(-1));
        var free = await Insert(Now);
        await using var connection = await DataSource.OpenConnectionAsync(Token);
        await using var transaction = await connection.BeginTransactionAsync(Token);
        await using var hold = connection.CreateCommand();
        hold.Transaction = transaction;
        hold.CommandText = $"UPDATE {_table.Name} SET payload = payload WHERE id = @id";
        Parameter(hold, "@id", held);
        await hold.ExecuteNonQueryAsync(Token);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        var batch = await _store.ClaimAsync(10, Now, Now + Claim, timeout.Token);

        Assert.Equal([free], batch.Select(m => m.Id));
    }

    [Fact]
    public async Task Running_the_schema_script_again_keeps_the_rows()
    {
        var id = await Insert(Now);

        await using (var again = DataSource.CreateCommand(CreateTableSql(_table.Name)))
        {
            await again.ExecuteNonQueryAsync(Token);
        }

        Assert.Equal([id], (await _store.ClaimAsync(10, Now, Now + Claim, Token)).Select(m => m.Id));
    }

    protected abstract SqlOutboxStore CreateStore(OutboxTable table);

    protected abstract string CreateTableSql(string table);

    private async Task<Guid> Insert(DateTimeOffset createdAt, string? orderingKey = null)
    {
        var message = new OutboxMessage(Guid.CreateVersion7(), "orders.placed", "{}", createdAt, orderingKey);
        await Insert(message);
        return message.Id;
    }

    private async Task Insert(OutboxMessage message)
    {
        await using var insert = DataSource.CreateCommand(
            $"INSERT INTO {_table.Name} (id, type, payload, created_at, ordering_key, trace_parent) "
            + "VALUES (@id, @type, @payload, @created_at, @ordering_key, @trace_parent)");
        Parameter(insert, "@id", message.Id);
        Parameter(insert, "@type", message.Type);
        Parameter(insert, "@payload", message.Payload);
        Parameter(insert, "@created_at", message.CreatedAt);
        Parameter(insert, "@ordering_key", message.OrderingKey);
        Parameter(insert, "@trace_parent", message.TraceParent);
        await insert.ExecuteNonQueryAsync(Token);
    }

    private async Task<string?> LastError(Guid id)
    {
        await using var select = DataSource.CreateCommand($"SELECT last_error FROM {_table.Name} WHERE id = @id");
        Parameter(select, "@id", id);
        return await select.ExecuteScalarAsync(Token) as string;
    }

    private static void Parameter(DbCommand command, string name, object? value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value ?? DBNull.Value;
        command.Parameters.Add(parameter);
    }
}
