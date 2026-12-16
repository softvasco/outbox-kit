namespace OutboxKit;

public sealed class OutboxBacklogOptions
{
    /// <summary>How often the backlog is read. Each read is one count over the pending rows.</summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(15);

    internal bool IsValid => Interval > TimeSpan.Zero;
}
