using Npgsql;
using OutboxKit.Sample.Contracts;

namespace OutboxKit.Sample.OrdersApi;

internal sealed record PlaceOrderRequest(string Customer, decimal Amount, string Currency);

internal static class PlaceOrder
{
    private const int MaxCustomerLength = 200;

    public static async Task<IResult> HandleAsync(
        PlaceOrderRequest request, NpgsqlDataSource dataSource, IOutbox outbox, TimeProvider clock, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(request.Customer) || request.Customer.Length > MaxCustomerLength)
        {
            return Results.Problem($"customer must be 1 to {MaxCustomerLength} characters", statusCode: StatusCodes.Status400BadRequest);
        }

        if (request.Amount <= 0 || request.Currency is not { Length: 3 })
        {
            return Results.Problem("amount must be positive and currency a three-letter code", statusCode: StatusCodes.Status400BadRequest);
        }

        var order = new OrderPlaced(Guid.CreateVersion7(), request.Customer, request.Amount, request.Currency.ToUpperInvariant());

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await using (var insert = new NpgsqlCommand(
            "INSERT INTO orders (id, customer, amount, currency, placed_at) VALUES (@id, @customer, @amount, @currency, @placed_at)",
            connection,
            transaction))
        {
            insert.Parameters.AddWithValue("id", order.OrderId);
            insert.Parameters.AddWithValue("customer", order.Customer);
            insert.Parameters.AddWithValue("amount", order.Amount);
            insert.Parameters.AddWithValue("currency", order.Currency);
            insert.Parameters.AddWithValue("placed_at", clock.GetUtcNow());
            await insert.ExecuteNonQueryAsync(cancellationToken);
        }

        // same transaction as the order: either both are saved or neither is
        await outbox.EnqueueAsync(order, transaction, orderingKey: order.Customer, cancellationToken);
        await transaction.CommitAsync(cancellationToken);

        return Results.Created($"/orders/{order.OrderId}", order);
    }
}
