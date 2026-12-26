namespace OutboxKit;

/// <summary>Hands out pending messages and records what happened to each one.</summary>
public interface IOutboxStore
{
    /// <summary>Claims a batch of the oldest messages that are free, due and not parked.</summary>
    Task<IReadOnlyList<OutboxMessage>> ClaimAsync(
        int batchSize, DateTimeOffset now, DateTimeOffset claimedUntil, CancellationToken cancellationToken);

    Task MarkDispatchedAsync(OutboxMessage message, DateTimeOffset dispatchedAt, CancellationToken cancellationToken);

    /// <summary>Marks several messages at once. Without an override it marks them one by one.</summary>
    async Task MarkDispatchedAsync(
        IReadOnlyCollection<OutboxMessage> messages, DateTimeOffset dispatchedAt, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);

        foreach (var message in messages)
        {
            await MarkDispatchedAsync(message, dispatchedAt, cancellationToken);
        }
    }

    /// <summary>Counts a failed send; no relay takes the message again before retryAt.</summary>
    Task MarkFailedAsync(OutboxMessage message, DateTimeOffset retryAt, string reason, CancellationToken cancellationToken);

    /// <summary>Counts a failed send and parks the message for good.</summary>
    Task MarkDeadLetteredAsync(
        OutboxMessage message, DateTimeOffset deadLetteredAt, string reason, CancellationToken cancellationToken);
}
