namespace OutboxKit;

/// <summary>Messages the relay gave up on, for someone to look at and then send again or drop.</summary>
public interface IOutboxDeadLetters
{
    /// <summary>The dead-lettered messages, oldest dead letter first.</summary>
    Task<IReadOnlyList<DeadLetteredMessage>> ListDeadLetteredAsync(int limit, CancellationToken cancellationToken);

    /// <summary>Puts the message back in the queue with its attempts reset; false if it isn't dead-lettered.</summary>
    Task<bool> RetryDeadLetteredAsync(Guid id, CancellationToken cancellationToken);

    /// <summary>Deletes the message; false if it isn't dead-lettered.</summary>
    Task<bool> DiscardDeadLetteredAsync(Guid id, CancellationToken cancellationToken);
}

/// <summary>A message the relay stopped sending, with the error of its last attempt.</summary>
public sealed record DeadLetteredMessage(
    Guid Id,
    string Type,
    string Payload,
    string? OrderingKey,
    DateTimeOffset CreatedAt,
    DateTimeOffset DeadLetteredAt,
    int Attempts,
    string? LastError);
