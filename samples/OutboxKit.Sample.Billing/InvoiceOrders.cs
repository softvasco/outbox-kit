using Npgsql;
using OutboxKit.Inbox;
using OutboxKit.Sample.Contracts;

namespace OutboxKit.Sample.Billing;

internal sealed record Invoice(Guid OrderId, string Customer, decimal Amount, string Currency, DateTimeOffset IssuedAt);

internal sealed class InvoiceOrders(NpgsqlDataSource dataSource, IInbox inbox, TimeProvider clock)
{
    private const string Consumer = "billing";
    private const int ListLimit = 50;

    /// <summary>Issues the invoice unless this message was handled before, and returns whether it ran.</summary>
    public async Task<bool> HandleAsync(string messageId, OrderPlaced order, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        var handled = await inbox.HandleOnceAsync(messageId, Consumer, transaction, async (tx, ct) =>
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO invoices (order_id, customer, amount, currency, issued_at) VALUES (@order_id, @customer, @amount, @currency, @issued_at)",
                connection,
                (NpgsqlTransaction)tx);
            insert.Parameters.AddWithValue("order_id", order.OrderId);
            insert.Parameters.AddWithValue("customer", order.Customer);
            insert.Parameters.AddWithValue("amount", order.Amount);
            insert.Parameters.AddWithValue("currency", order.Currency);
            insert.Parameters.AddWithValue("issued_at", clock.GetUtcNow());
            await insert.ExecuteNonQueryAsync(ct);
        }, cancellationToken);

        await transaction.CommitAsync(cancellationToken);
        return handled;
    }

    public static async Task<IReadOnlyList<Invoice>> ListAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(
            $"SELECT order_id, customer, amount, currency, issued_at FROM invoices ORDER BY issued_at DESC LIMIT {ListLimit}");
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        var invoices = new List<Invoice>();
        while (await reader.ReadAsync(cancellationToken))
        {
            invoices.Add(new Invoice(
                reader.GetGuid(0), reader.GetString(1), reader.GetDecimal(2), reader.GetString(3), reader.GetFieldValue<DateTimeOffset>(4)));
        }

        return invoices;
    }
}
