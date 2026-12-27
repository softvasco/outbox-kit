using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace OutboxKit.Dispatching.Tests;

public class OutboxDispatcherHealthCheckTests
{
    private static readonly TimeSpan StalledAfter = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Claim = TimeSpan.FromSeconds(30);

    private readonly InMemoryOutboxStore _store = new();
    private readonly RecordingTransport _transport = new();
    private readonly FakeTimeProvider _time = new();
    private readonly OutboxDispatcher _dispatcher;
    private readonly OutboxDispatcherHealthCheck _check;

    public OutboxDispatcherHealthCheckTests()
    {
        _dispatcher = new OutboxDispatcher(_store, _transport, _time);
        _check = new OutboxDispatcherHealthCheck(
            _dispatcher, _time, Options.Create(new OutboxDispatcherOptions { StalledAfter = StalledAfter }));
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_dispatcher_that_just_started_is_healthy()
    {
        Assert.Equal(HealthStatus.Healthy, (await Check()).Status);
    }

    [Fact]
    public async Task A_dispatcher_that_keeps_finishing_batches_stays_healthy()
    {
        _time.Advance(StalledAfter - TimeSpan.FromSeconds(1));
        await _dispatcher.DispatchBatchAsync(10, Claim, Token);
        _time.Advance(StalledAfter - TimeSpan.FromSeconds(1));

        Assert.Equal(HealthStatus.Healthy, (await Check()).Status);
    }

    [Fact]
    public async Task It_only_counts_as_stalled_once_the_limit_has_passed()
    {
        _time.Advance(StalledAfter);
        Assert.Equal(HealthStatus.Healthy, (await Check()).Status);

        _time.Advance(TimeSpan.FromTicks(1));
        Assert.Equal(HealthStatus.Unhealthy, (await Check()).Status);
    }

    [Fact]
    public async Task A_dispatcher_whose_sends_keep_failing_is_reported_stalled()
    {
        var message = _store.Add();
        _transport.FailOn(message, times: int.MaxValue);
        _time.Advance(TimeSpan.FromSeconds(10));
        await Assert.ThrowsAsync<HttpRequestException>(() => _dispatcher.DispatchBatchAsync(10, Claim, Token));
        _time.Advance(StalledAfter);

        var result = await Check(HealthStatus.Degraded);

        Assert.Equal(HealthStatus.Degraded, result.Status);
        Assert.Equal(StalledAfter + TimeSpan.FromSeconds(10), result.Data["sinceLastBatch"]);
    }

    [Fact]
    public void The_health_check_is_registered_under_its_name()
    {
        var services = new ServiceCollection();
        services.AddHealthChecks().AddOutboxDispatcher(tags: ["ready"]);

        var options = services.BuildServiceProvider().GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value;

        var registration = Assert.Single(options.Registrations, r => r.Name == "outbox-dispatcher");
        Assert.Equal(["ready"], registration.Tags);
    }

    private Task<HealthCheckResult> Check(HealthStatus failureStatus = HealthStatus.Unhealthy) =>
        _check.CheckHealthAsync(
            new HealthCheckContext
            {
                Registration = new HealthCheckRegistration("outbox-dispatcher", _check, failureStatus, tags: null),
            },
            Token);
}
