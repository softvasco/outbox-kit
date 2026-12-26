using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace OutboxKit;

public static class OutboxServiceCollectionExtensions
{
    /// <summary>
    /// Runs the dispatcher as a hosted service. Register an <see cref="IOutboxStore"/> and an <see cref="IMessageTransport"/>
    /// as singletons too: the dispatcher lives as long as the host.
    /// </summary>
    public static IServiceCollection AddOutboxDispatcher(this IServiceCollection services, Action<OutboxDispatcherOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions<OutboxDispatcherOptions>()
            .Configure(options => configure?.Invoke(options))
            .Validate(options => options.IsValid, "PollingInterval and ClaimDuration must be positive, BatchSize and MarkBatchSize at least 1, Retry.MaxAttempts at least 1, and 0 < Retry.FirstDelay <= Retry.MaxDelay.")
            .ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton(provider => provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value.Retry);
        services.TryAddSingleton(provider => new OutboxMetrics(provider.GetService<IMeterFactory>()));
        services.TryAddSingleton(provider => new OutboxDispatcher(
            provider.GetRequiredService<IOutboxStore>(),
            provider.GetRequiredService<IMessageTransport>(),
            provider.GetRequiredService<TimeProvider>(),
            provider.GetRequiredService<OutboxRetryPolicy>(),
            provider.GetService<ILogger<OutboxDispatcher>>(),
            provider.GetRequiredService<OutboxMetrics>(),
            provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value.MarkBatchSize));
        services.AddHostedService<OutboxDispatcherService>();
        return services;
    }

    /// <summary>
    /// Reads the pending count and the oldest pending message on an interval for the <c>outbox.messages.pending</c> and
    /// <c>outbox.messages.oldest_pending.age</c> gauges. The registered <see cref="IOutboxStore"/> must also be an
    /// <see cref="IOutboxBacklog"/>, as the PostgreSQL and SQL Server stores are, unless you register one yourself.
    /// </summary>
    public static IServiceCollection AddOutboxBacklogMetrics(this IServiceCollection services, Action<OutboxBacklogOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions<OutboxBacklogOptions>()
            .Configure(options => configure?.Invoke(options))
            .Validate(options => options.IsValid, "Interval must be positive.")
            .ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton(provider => new OutboxMetrics(provider.GetService<IMeterFactory>()));
        services.TryAddSingleton(provider => provider.GetRequiredService<IOutboxStore>() as IOutboxBacklog
            ?? throw new InvalidOperationException(
                $"{provider.GetRequiredService<IOutboxStore>().GetType().Name} can't read its backlog. Register an IOutboxBacklog."));
        services.AddHostedService<OutboxBacklogMonitor>();
        return services;
    }

    /// <summary>Deletes old dispatched messages in the background.</summary>
    public static IServiceCollection AddOutboxRetention(this IServiceCollection services, Action<OutboxRetentionOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions<OutboxRetentionOptions>()
            .Configure(options => configure?.Invoke(options))
            .Validate(options => options.IsValid, "RetainFor and Interval must be positive and BatchSize at least 1.")
            .ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);
        services.AddHostedService<OutboxRetentionService>();
        return services;
    }
}
