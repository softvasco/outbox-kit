using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace OutboxKit;

/// <summary>Fails when the oldest pending message has waited longer than maxAge.</summary>
public sealed class OutboxBacklogHealthCheck : IHealthCheck
{
    public const string Name = "outbox-backlog";
    public static readonly TimeSpan DefaultMaxAge = TimeSpan.FromMinutes(5);

    private readonly IOutboxBacklog _backlog;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _maxAge;

    public OutboxBacklogHealthCheck(IOutboxBacklog backlog, TimeProvider timeProvider, TimeSpan maxAge)
    {
        ArgumentNullException.ThrowIfNull(backlog);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxAge, TimeSpan.Zero);

        _backlog = backlog;
        _timeProvider = timeProvider;
        _maxAge = maxAge;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        var snapshot = await _backlog.ReadBacklogAsync(cancellationToken);
        var age = snapshot.OldestCreatedAt is { } oldest ? _timeProvider.GetUtcNow() - oldest : TimeSpan.Zero;
        var data = new Dictionary<string, object> { ["pending"] = snapshot.Pending, ["oldestPendingAge"] = age };

        // a relay that finishes batches but can't keep up passes the dispatcher check
        return age <= _maxAge
            ? HealthCheckResult.Healthy(data: data)
            : new HealthCheckResult(
                context.Registration.FailureStatus,
                $"The oldest of {snapshot.Pending} pending outbox messages has waited {age:g}.",
                data: data);
    }
}

public static class OutboxBacklogHealthChecksBuilderExtensions
{
    /// <summary>Adds the backlog check, reading the registered IOutboxBacklog or the store.</summary>
    public static IHealthChecksBuilder AddOutboxBacklog(
        this IHealthChecksBuilder builder,
        TimeSpan? maxAge = null,
        string name = OutboxBacklogHealthCheck.Name,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var limit = maxAge ?? OutboxBacklogHealthCheck.DefaultMaxAge;
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(limit, TimeSpan.Zero, nameof(maxAge));

        return builder.Add(new HealthCheckRegistration(
            name,
            provider => new OutboxBacklogHealthCheck(
                ResolveBacklog(provider), provider.GetService<TimeProvider>() ?? TimeProvider.System, limit),
            failureStatus,
            tags ?? []));
    }

    private static IOutboxBacklog ResolveBacklog(IServiceProvider provider) =>
        provider.GetService<IOutboxBacklog>()
        ?? provider.GetRequiredService<IOutboxStore>() as IOutboxBacklog
        ?? throw new InvalidOperationException(
            $"{provider.GetRequiredService<IOutboxStore>().GetType().Name} can't read its backlog. Register an IOutboxBacklog.");
}
