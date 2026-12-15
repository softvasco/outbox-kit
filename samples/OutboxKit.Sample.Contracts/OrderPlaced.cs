namespace OutboxKit.Sample.Contracts;

public sealed record OrderPlaced(Guid OrderId, string Customer, decimal Amount, string Currency)
{
    public const string Name = "orders.placed";
}
