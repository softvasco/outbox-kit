using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace OutboxKit.Dispatching.Tests;

public sealed class OutboxServiceCollectionExtensionsTests
{
    [Fact]
    public void The_dispatcher_runs_as_a_hosted_service()
    {
        using var provider = Services().AddOutboxDispatcher().BuildServiceProvider(validateScopes: true);

        Assert.Single(provider.GetServices<IHostedService>().OfType<OutboxDispatcherService>());
    }

    [Fact]
    public void Options_come_from_the_callback()
    {
        using var provider = Services()
            .AddOutboxDispatcher(o => (o.PollingInterval, o.BatchSize) = (TimeSpan.FromSeconds(3), 50))
            .BuildServiceProvider();

        var options = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;

        Assert.Equal(TimeSpan.FromSeconds(3), options.PollingInterval);
        Assert.Equal(50, options.BatchSize);
    }

    [Fact]
    public void Bad_options_fail_when_resolved_not_on_the_first_poll()
    {
        using var provider = Services().AddOutboxDispatcher(o => o.BatchSize = 0).BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value);
    }

    [Fact]
    public void The_retry_policy_from_the_options_reaches_the_dispatcher()
    {
        var retry = new OutboxRetryPolicy { MaxAttempts = 3 };
        using var provider = Services().AddOutboxDispatcher(o => o.Retry = retry).BuildServiceProvider();

        provider.GetRequiredService<OutboxDispatcher>();

        Assert.Same(retry, provider.GetRequiredService<OutboxRetryPolicy>());
    }

    [Fact]
    public async Task The_relay_starts_the_counters_of_every_registered_type_at_zero()
    {
        await using var provider = Services()
            .AddSingleton<IMeterFactory, TestMeterFactory>()
            .AddSingleton(new MessageTypeRegistry([new(typeof(string), "orders.placed"), new(typeof(int), "orders.cancelled")]))
            .AddOutboxDispatcher()
            .BuildServiceProvider();
        using var deadLettered = new MetricCollector<long>(
            provider.GetRequiredService<IMeterFactory>(), OutboxMetrics.MeterName, "outbox.messages.dead_lettered");
        var relay = provider.GetServices<IHostedService>().OfType<OutboxDispatcherService>().Single();

        await relay.StartAsync(TestContext.Current.CancellationToken);
        await deadLettered.WaitForMeasurementsAsync(2, TimeSpan.FromSeconds(10));
        await relay.StopAsync(TestContext.Current.CancellationToken);

        var started = deadLettered.GetMeasurementSnapshot();
        Assert.All(started, m => Assert.Equal(0, m.Value));
        Assert.Equal(["orders.cancelled", "orders.placed"], started.Select(m => m.Tags["outbox.message.type"]).Order());
    }

    [Fact]
    public async Task The_mark_batch_size_from_the_options_reaches_the_dispatcher()
    {
        var store = new InMemoryOutboxStore();
        store.Add();
        store.Add();
        await using var provider = new ServiceCollection()
            .AddSingleton<IOutboxStore>(store)
            .AddSingleton<IMessageTransport>(new RecordingTransport())
            .AddOutboxDispatcher(o => o.MarkBatchSize = 2)
            .BuildServiceProvider();

        await provider.GetRequiredService<OutboxDispatcher>()
            .DispatchBatchAsync(10, TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        Assert.Equal([2], store.MarkedTogether);
    }

    [Fact]
    public void A_retry_policy_that_never_sends_is_refused_on_resolve()
    {
        using var provider = Services().AddOutboxDispatcher(o => o.Retry = new OutboxRetryPolicy { MaxAttempts = 0 }).BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value);
    }

    public static TheoryData<string, Action<OutboxDispatcherOptions>> ZeroSettings() => new()
    {
        { "polling interval", o => o.PollingInterval = TimeSpan.Zero },
        { "batch size", o => o.BatchSize = 0 },
        { "mark batch size", o => o.MarkBatchSize = 0 },
        { "claim duration", o => o.ClaimDuration = TimeSpan.Zero },
        { "stalled after", o => o.StalledAfter = TimeSpan.Zero },
        { "first delay", o => o.Retry = new OutboxRetryPolicy { FirstDelay = TimeSpan.Zero } },
    };

    [Theory]
    [MemberData(nameof(ZeroSettings), DisableDiscoveryEnumeration = true)]
    public void Zero_is_refused_for_every_setting(string setting, Action<OutboxDispatcherOptions> set)
    {
        using var provider = Services().AddOutboxDispatcher(set).BuildServiceProvider();

        var refused = Record.Exception(() => provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value);

        Assert.True(refused is OptionsValidationException, $"a {setting} of zero went through");
    }

    [Fact]
    public void The_smallest_settings_that_make_sense_are_accepted()
    {
        using var provider = Services().AddOutboxDispatcher(o =>
        {
            o.BatchSize = 1;
            o.MarkBatchSize = 1;
            o.Retry = new OutboxRetryPolicy { MaxAttempts = 1, FirstDelay = TimeSpan.FromSeconds(1), MaxDelay = TimeSpan.FromSeconds(1) };
        }).BuildServiceProvider();

        Assert.Equal(1, provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value.BatchSize);
    }

    [Fact]
    public void A_time_provider_the_app_already_registered_is_kept()
    {
        var clock = new Microsoft.Extensions.Time.Testing.FakeTimeProvider();
        using var provider = Services().AddSingleton<TimeProvider>(clock).AddOutboxDispatcher().BuildServiceProvider();

        Assert.Same(clock, provider.GetRequiredService<TimeProvider>());
    }

    private static IServiceCollection Services() =>
        new ServiceCollection()
            .AddLogging()
            .AddSingleton<IOutboxStore, InMemoryOutboxStore>()
            .AddSingleton<IMessageTransport, RecordingTransport>();
}
