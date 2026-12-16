using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Time.Testing;

namespace OutboxKit.Tests.Dispatching;

public class OutboxBacklogHealthCheckTests
{
    private static readonly TimeSpan MaxAge = TimeSpan.FromMinutes(5);

    private readonly FakeTimeProvider _time = new();

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_empty_outbox_is_healthy()
    {
        var result = await Check(new OutboxBacklogSnapshot(0, null));

        Assert.Equal(HealthStatus.Healthy, result.Status);
        Assert.Equal(0L, result.Data["pending"]);
        Assert.Equal(TimeSpan.Zero, result.Data["oldestPendingAge"]);
    }

    [Fact]
    public async Task A_backlog_whose_oldest_message_is_within_the_limit_is_healthy()
    {
        var result = await Check(new OutboxBacklogSnapshot(500, _time.GetUtcNow() - MaxAge));

        Assert.Equal(HealthStatus.Healthy, result.Status);
    }

    [Fact]
    public async Task A_message_waiting_past_the_limit_reports_the_failure_status()
    {
        var waited = MaxAge + TimeSpan.FromSeconds(1);

        var result = await Check(new OutboxBacklogSnapshot(3, _time.GetUtcNow() - waited), HealthStatus.Degraded);

        Assert.Equal(HealthStatus.Degraded, result.Status);
        Assert.Equal(3L, result.Data["pending"]);
        Assert.Equal(waited, result.Data["oldestPendingAge"]);
    }

    [Fact]
    public async Task The_check_reads_the_store_when_it_can_read_its_backlog()
    {
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<TimeProvider>(_time);
        services.AddSingleton<IOutboxStore>(new BacklogStore(new OutboxBacklogSnapshot(1, _time.GetUtcNow() - TimeSpan.FromHours(1))));
        services.AddHealthChecks().AddOutboxBacklog(maxAge: MaxAge);

        var report = await services.BuildServiceProvider().GetRequiredService<HealthCheckService>().CheckHealthAsync(Token);

        Assert.Equal(HealthStatus.Unhealthy, report.Entries["outbox-backlog"].Status);
    }

    [Fact]
    public async Task A_store_that_cannot_read_its_backlog_is_a_wiring_error_with_a_clear_message()
    {
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<IOutboxStore>(new InMemoryOutboxStore());
        services.AddHealthChecks().AddOutboxBacklog();
        var health = services.BuildServiceProvider().GetRequiredService<HealthCheckService>();

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => health.CheckHealthAsync(Token));

        Assert.Contains("Register an IOutboxBacklog", error.Message);
    }

    [Fact]
    public void A_limit_that_is_not_positive_is_rejected()
    {
        var builder = new ServiceCollection().AddHealthChecks();

        Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddOutboxBacklog(maxAge: TimeSpan.Zero));
    }

    private Task<HealthCheckResult> Check(OutboxBacklogSnapshot snapshot, HealthStatus failureStatus = HealthStatus.Unhealthy)
    {
        var check = new OutboxBacklogHealthCheck(new BacklogStore(snapshot), _time, MaxAge);
        return check.CheckHealthAsync(
            new HealthCheckContext { Registration = new HealthCheckRegistration("outbox-backlog", check, failureStatus, tags: null) },
            Token);
    }

    private sealed class BacklogStore(OutboxBacklogSnapshot snapshot) : InMemoryOutboxStore, IOutboxBacklog
    {
        public Task<OutboxBacklogSnapshot> ReadBacklogAsync(CancellationToken cancellationToken) => Task.FromResult(snapshot);
    }
}
