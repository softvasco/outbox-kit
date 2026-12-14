using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace OutboxKit;

/// <summary>Reports the relay stalled when no batch finished within StalledAfter.</summary>
public sealed class OutboxDispatcherHealthCheck : IHealthCheck
{
    public const string Name = "outbox-dispatcher";

    private readonly OutboxDispatcher _dispatcher;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _stalledAfter;

    public OutboxDispatcherHealthCheck(
        OutboxDispatcher dispatcher, TimeProvider timeProvider, IOptions<OutboxDispatcherOptions> options)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(options);

        options.Value.Validate();
        _dispatcher = dispatcher;
        _timeProvider = timeProvider;
        _stalledAfter = options.Value.StalledAfter;
    }

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        var since = _timeProvider.GetUtcNow() - _dispatcher.LastBatchCompletedAt;
        var data = new Dictionary<string, object> { ["sinceLastBatch"] = since };

        // an empty outbox still finishes a batch each poll, so silence means a failing store or broker
        return Task.FromResult(since <= _stalledAfter
            ? HealthCheckResult.Healthy(data: data)
            : new HealthCheckResult(
                context.Registration.FailureStatus,
                $"No outbox batch has finished for {since:g}; sends or claims are failing.",
                data: data));
    }
}

public static class OutboxHealthChecksBuilderExtensions
{
    /// <summary>Adds the dispatcher check. Needs AddOutboxDispatcher on the same services.</summary>
    public static IHealthChecksBuilder AddOutboxDispatcher(
        this IHealthChecksBuilder builder,
        string name = OutboxDispatcherHealthCheck.Name,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddCheck<OutboxDispatcherHealthCheck>(name, failureStatus, tags ?? []);
    }
}
