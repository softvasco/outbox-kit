using System.Diagnostics.Metrics;

namespace OutboxKit;

/// <summary>
/// Counters and timings for the relay. Add <see cref="MeterName"/> to your meter provider to export them.
/// </summary>
public sealed class OutboxMetrics
{
    public const string MeterName = "OutboxKit";

    private readonly Counter<long> _sent;
    private readonly Counter<long> _failed;
    private readonly Counter<long> _deadLettered;
    private readonly Histogram<double> _latency;
    private Backlog? _backlog;

    /// <param name="meterFactory">The host's factory, so tests and several hosts in one process don't share instruments.</param>
    public OutboxMetrics(IMeterFactory? meterFactory = null)
    {
        var meter = meterFactory?.Create(MeterName) ?? new Meter(MeterName);
        _sent = meter.CreateCounter<long>("outbox.messages.sent", "{message}", "Messages handed to the transport and marked dispatched.");
        _failed = meter.CreateCounter<long>("outbox.sends.failed", "{send}", "Sends that threw and were left for a retry.");
        _deadLettered = meter.CreateCounter<long>("outbox.messages.dead_lettered", "{message}", "Messages that ran out of attempts.");
        _latency = meter.CreateHistogram<double>(
            "outbox.dispatch.latency", "s", "Time from saving a message to sending it, retries included.",
            advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 90, 120, 180, 300] });

        // gauges report nothing until the backlog monitor has read the table once, rather than a made-up zero
        meter.CreateObservableGauge(
            "outbox.messages.pending",
            () => Volatile.Read(ref _backlog) is { } backlog ? [new Measurement<long>(backlog.Pending)] : Array.Empty<Measurement<long>>(),
            "{message}",
            "Messages neither sent nor dead-lettered, as of the last backlog read.");
        meter.CreateObservableGauge(
            "outbox.messages.oldest_pending.age",
            () => Volatile.Read(ref _backlog) is { } backlog ? [new Measurement<double>(backlog.OldestAgeSeconds)] : Array.Empty<Measurement<double>>(),
            "s",
            "How long the oldest pending message has waited, as of the last backlog read. 0 when nothing is pending.");
    }

    internal void RecordBacklog(OutboxBacklogSnapshot snapshot, DateTimeOffset readAt)
    {
        var age = snapshot.OldestCreatedAt is { } oldest ? Math.Max(0, (readAt - oldest).TotalSeconds) : 0;
        Volatile.Write(ref _backlog, new Backlog(snapshot.Pending, age));
    }

    internal void Sent(OutboxMessage message, DateTimeOffset sentAt)
    {
        var type = TypeTag(message);
        _sent.Add(1, type);

        // clamp: clocks on two relays can disagree by a little, and a negative latency only adds noise
        _latency.Record(Math.Max(0, (sentAt - message.CreatedAt).TotalSeconds), type);
    }

    // a counter first exported at 2 has no increase for Prometheus to see, so the first failures would never show
    internal void StartAtZero(IEnumerable<string> messageTypes)
    {
        foreach (var name in messageTypes)
        {
            var type = TypeTag(name);
            _sent.Add(0, type);
            _failed.Add(0, type);
            _deadLettered.Add(0, type);
        }
    }

    internal void Failed(OutboxMessage message) => _failed.Add(1, TypeTag(message));

    internal void DeadLettered(OutboxMessage message) => _deadLettered.Add(1, TypeTag(message));

    private static KeyValuePair<string, object?> TypeTag(OutboxMessage message) => TypeTag(message.Type);

    private static KeyValuePair<string, object?> TypeTag(string messageType) => new("outbox.message.type", messageType);

    private sealed record Backlog(long Pending, double OldestAgeSeconds);
}
