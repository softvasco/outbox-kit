namespace OutboxKit;

/// <summary>How far behind the relay is: what's still waiting to be sent.</summary>
public interface IOutboxBacklog
{
    Task<OutboxBacklogSnapshot> ReadBacklogAsync(CancellationToken cancellationToken);
}

/// <summary>Messages neither sent nor dead-lettered, and when the oldest of them was saved (null when there are none).</summary>
public sealed record OutboxBacklogSnapshot(long Pending, DateTimeOffset? OldestCreatedAt);
