using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace OutboxKit;

/// <summary>Reads the backlog on an interval and hands it to <see cref="OutboxMetrics"/> for the pending gauges.</summary>
public sealed partial class OutboxBacklogMonitor : BackgroundService
{
    private readonly IOutboxBacklog _backlog;
    private readonly OutboxMetrics _metrics;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _interval;
    private readonly ILogger<OutboxBacklogMonitor> _logger;

    public OutboxBacklogMonitor(
        IOutboxBacklog backlog,
        OutboxMetrics metrics,
        TimeProvider timeProvider,
        IOptions<OutboxBacklogOptions> options,
        ILogger<OutboxBacklogMonitor> logger)
    {
        ArgumentNullException.ThrowIfNull(backlog);
        ArgumentNullException.ThrowIfNull(metrics);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _backlog = backlog;
        _metrics = metrics;
        _timeProvider = timeProvider;
        _interval = options.Value.Interval;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                await ReadOnceAsync(stoppingToken);
                await Task.Delay(_interval, _timeProvider, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // host shutdown
        }
    }

    private async Task ReadOnceAsync(CancellationToken stoppingToken)
    {
        try
        {
            var snapshot = await _backlog.ReadBacklogAsync(stoppingToken);
            _metrics.RecordBacklog(snapshot, _timeProvider.GetUtcNow());
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !stoppingToken.IsCancellationRequested)
        {
            // the gauges keep the last value; a database blip shouldn't stop the monitor
            LogReadFailed(exception);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Reading the outbox backlog failed; it is tried again after the interval.")]
    private partial void LogReadFailed(Exception exception);
}
