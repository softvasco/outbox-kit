using System.Diagnostics.Metrics;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace OutboxKit.Tests.Dispatching;

public sealed class OutboxMetricsTests : IDisposable
{
    private static readonly TimeSpan Claim = TimeSpan.FromSeconds(30);

    private readonly TestMeterFactory _meters = new();
    private readonly InMemoryOutboxStore _store = new();
    private readonly RecordingTransport _transport = new();
    private readonly FakeTimeProvider _time = new(DateTimeOffset.UnixEpoch);

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public void Dispose() => _meters.Dispose();

    [Fact]
    public async Task Each_sent_message_is_counted_with_its_type_and_how_long_it_waited()
    {
        using var sent = Collect<long>("outbox.messages.sent");
        using var latency = Collect<double>("outbox.dispatch.latency");
        _store.Add(type: "orders.placed");
        _time.Advance(TimeSpan.FromSeconds(3));

        await Dispatcher().DispatchBatchAsync(10, Claim, Token);

        var count = Assert.Single(sent.GetMeasurementSnapshot());
        Assert.Equal(1, count.Value);
        Assert.Equal("orders.placed", count.Tags["outbox.message.type"]);
        Assert.Equal(3, Assert.Single(latency.GetMeasurementSnapshot()).Value);
    }

    [Fact]
    public async Task A_failed_send_is_counted_as_failed_and_not_as_sent()
    {
        using var sent = Collect<long>("outbox.messages.sent");
        using var failed = Collect<long>("outbox.sends.failed");
        _transport.FailOn(_store.Add());

        await Assert.ThrowsAsync<HttpRequestException>(() => Dispatcher().DispatchBatchAsync(10, Claim, Token));

        Assert.Empty(sent.GetMeasurementSnapshot());
        Assert.Equal(1, Assert.Single(failed.GetMeasurementSnapshot()).Value);
    }

    [Fact]
    public async Task The_last_allowed_failure_counts_as_a_dead_letter_not_a_retry()
    {
        using var failed = Collect<long>("outbox.sends.failed");
        using var deadLettered = Collect<long>("outbox.messages.dead_lettered");
        _transport.FailOn(_store.Add(attempts: 2));

        await Assert.ThrowsAsync<HttpRequestException>(
            () => Dispatcher(new OutboxRetryPolicy { MaxAttempts = 3 }).DispatchBatchAsync(10, Claim, Token));

        Assert.Empty(failed.GetMeasurementSnapshot());
        Assert.Equal(1, Assert.Single(deadLettered.GetMeasurementSnapshot()).Value);
    }

    [Fact]
    public void The_pending_gauges_report_nothing_before_the_backlog_is_read()
    {
        _ = new OutboxMetrics(_meters);
        using var pending = Collect<long>("outbox.messages.pending");

        pending.RecordObservableInstruments();

        Assert.Empty(pending.GetMeasurementSnapshot());
    }

    [Fact]
    public async Task The_monitor_reports_the_pending_count_and_the_age_of_the_oldest_message()
    {
        var metrics = new OutboxMetrics(_meters);
        using var pending = Collect<long>("outbox.messages.pending");
        using var age = Collect<double>("outbox.messages.oldest_pending.age");
        var backlog = new StubBacklog(new OutboxBacklogSnapshot(42, _time.GetUtcNow() - TimeSpan.FromSeconds(90)));
        using var monitor = new OutboxBacklogMonitor(
            backlog, metrics, _time, Options.Create(new OutboxBacklogOptions()), NullLogger<OutboxBacklogMonitor>.Instance);

        await monitor.StartAsync(Token);
        await backlog.Reads.WaitAsync(Token);

        // the read has returned but the monitor may not have recorded it yet
        while (pending.LastMeasurement is null)
        {
            await Task.Delay(10, Token);
            pending.RecordObservableInstruments();
        }

        age.RecordObservableInstruments();
        await monitor.StopAsync(Token);

        Assert.Equal(42, pending.LastMeasurement?.Value);
        Assert.Equal(90, age.LastMeasurement?.Value);
    }

    private OutboxDispatcher Dispatcher(OutboxRetryPolicy? retry = null) =>
        new(_store, _transport, _time, retry, metrics: new OutboxMetrics(_meters));

    private MetricCollector<T> Collect<T>(string instrument)
        where T : struct => new(_meters, OutboxMetrics.MeterName, instrument);

    private sealed class TestMeterFactory : IMeterFactory
    {
        private readonly List<Meter> _created = [];

        public Meter Create(MeterOptions options)
        {
            var meter = new Meter(options.Name, options.Version, options.Tags, scope: this);
            _created.Add(meter);
            return meter;
        }

        public void Dispose() => _created.ForEach(m => m.Dispose());
    }

    private sealed class StubBacklog(OutboxBacklogSnapshot snapshot) : IOutboxBacklog
    {
        public SemaphoreSlim Reads { get; } = new(0);

        public Task<OutboxBacklogSnapshot> ReadBacklogAsync(CancellationToken cancellationToken)
        {
            Reads.Release();
            return Task.FromResult(snapshot);
        }
    }
}
