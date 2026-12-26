namespace OutboxKit;

public sealed class OutboxDispatcherOptions
{
    /// <summary>How long to wait after a batch that wasn't full before looking again.</summary>
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromSeconds(1);

    public int BatchSize { get; set; } = 100;

    /// <summary>
    /// How many sent messages are marked dispatched together. Higher is faster, but a relay that dies sends up to this
    /// many messages again.
    /// </summary>
    public int MarkBatchSize { get; set; } = 1;

    /// <summary>How long a claimed batch stays with this instance. A relay that dies frees its batch after this.</summary>
    public TimeSpan ClaimDuration { get; set; } = TimeSpan.FromSeconds(30);

    public OutboxRetryPolicy Retry { get; set; } = new();

    /// <summary>Time with no finished batch before the health check reports a stall.</summary>
    public TimeSpan StalledAfter { get; set; } = TimeSpan.FromMinutes(1);

    internal bool IsValid =>
        PollingInterval > TimeSpan.Zero && BatchSize >= 1 && MarkBatchSize >= 1 && ClaimDuration > TimeSpan.Zero
        && StalledAfter > TimeSpan.Zero && Retry is { IsValid: true };

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(PollingInterval, TimeSpan.Zero, nameof(PollingInterval));
        ArgumentOutOfRangeException.ThrowIfLessThan(BatchSize, 1, nameof(BatchSize));
        ArgumentOutOfRangeException.ThrowIfLessThan(MarkBatchSize, 1, nameof(MarkBatchSize));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(ClaimDuration, TimeSpan.Zero, nameof(ClaimDuration));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(StalledAfter, TimeSpan.Zero, nameof(StalledAfter));
        ArgumentNullException.ThrowIfNull(Retry);
        Retry.Validate();
    }
}
