using Azure;
using Azure.Messaging;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace OutboxKit.AzureEventGrid.Tests;

[Collection(SharedEventGridSimulator.Name)]
public sealed class EventGridTransportTests(EventGridSimulator simulator)
{
    private static readonly DateTimeOffset Now = new(2026, 12, 30, 21, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(10);

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_message_arrives_as_a_cloud_event_with_its_source_time_and_subject()
    {
        var message = Message("orders.placed", "order-42");

        await Transport().SendAsync(message, Token);

        var received = Assert.Single(await DeliveriesAsync(EventGridSimulator.Everything, message));
        Assert.Equal("/orders", received.Source);
        Assert.Equal(Now, received.Time);
        Assert.Equal("order-42", received.Subject);
        Assert.Equal("application/json", received.DataContentType);
    }

    [Fact]
    public async Task A_subscription_to_one_type_only_gets_that_type()
    {
        var placed = Message("orders.placed");
        var cancelled = Message("orders.cancelled");

        await Transport().SendAsync(cancelled, Token);
        await Transport().SendAsync(placed, Token);

        // the unfiltered subscription getting both means the filtered one had its chance too
        Assert.Equal(2, (await DeliveriesAsync(EventGridSimulator.Everything, cancelled, placed)).Count);
        Assert.Equal(placed.Id.ToString(), Assert.Single(await DeliveriesAsync(EventGridSimulator.PlacedOnly, placed)).Id);
        Assert.Empty(await simulator.DeliveriesAsync(EventGridSimulator.PlacedOnly, [cancelled.Id], 0, TimeSpan.Zero, Token));
    }

    [Fact]
    public async Task A_subscription_can_filter_on_the_subject_the_app_builds()
    {
        var transport = Transport(o => o.Subject = m => $"{(m.OrderingKey == "order-1" ? "eu" : "us")}/{m.OrderingKey}");
        var europe = Message("orders.placed", "order-1");
        var america = Message("orders.placed", "order-2");

        await transport.SendAsync(america, Token);
        await transport.SendAsync(europe, Token);

        Assert.Equal(2, (await DeliveriesAsync(EventGridSimulator.Everything, america, europe)).Count);
        Assert.Equal("eu/order-1", Assert.Single(await DeliveriesAsync(EventGridSimulator.EuropeOnly, europe)).Subject);
        Assert.Empty(await simulator.DeliveriesAsync(EventGridSimulator.EuropeOnly, [america.Id], 0, TimeSpan.Zero, Token));
    }

    [Fact]
    public async Task A_delivery_the_subscriber_refuses_comes_again_with_the_same_id()
    {
        var message = Message("orders.placed");
        simulator.RefuseOnce(EventGridSimulator.Everything, message.Id);

        await Transport().SendAsync(message, Token);

        // the first retry comes after ten seconds
        var received = await simulator.DeliveriesAsync(EventGridSimulator.Everything, [message.Id], 2, TimeSpan.FromSeconds(40), Token);
        Assert.Equal(2, received.Count);
    }

    [Fact]
    public async Task An_event_over_the_size_limit_fails_the_send()
    {
        var message = new OutboxMessage(Guid.CreateVersion7(), "orders.placed", $"\"{new string('x', 1_100_000)}\"", Now);

        var refused = await Assert.ThrowsAsync<RequestFailedException>(() => Transport().SendAsync(message, Token));

        Assert.Equal(413, refused.Status);
    }

    [Fact]
    public async Task A_payload_that_is_not_json_fails_the_send()
    {
        var message = new OutboxMessage(Guid.CreateVersion7(), "orders.placed", "<order/>", Now);

        await Assert.ThrowsAnyAsync<Exception>(() => Transport().SendAsync(message, Token));
    }

    [Fact]
    public void The_default_send_timeout_is_well_under_the_default_claim()
    {
        Assert.True(new EventGridTransportOptions().SendTimeout * 2 <= new OutboxDispatcherOptions().ClaimDuration);
    }

    [Theory]
    [InlineData("", 10)]
    [InlineData("not a uri", 10)]
    [InlineData("/orders", 0)]
    public void Options_without_a_source_uri_or_a_timeout_are_rejected(string source, int timeoutSeconds)
    {
        var options = new EventGridTransportOptions { Source = source, SendTimeout = TimeSpan.FromSeconds(timeoutSeconds) };

        Assert.ThrowsAny<ArgumentException>(() => new EventGridTransport(simulator.Client, options));
    }

    [Fact]
    public async Task The_registered_transport_sends_through_the_client_from_the_container()
    {
        await using var provider = new ServiceCollection()
            .AddSingleton(simulator.Client)
            .AddEventGridTransport(o => o.Source = "/orders")
            .BuildServiceProvider(validateScopes: true);
        var message = Message("orders.placed");

        await provider.GetRequiredService<IMessageTransport>().SendAsync(message, Token);

        Assert.Single(await DeliveriesAsync(EventGridSimulator.Everything, message));
    }

    [Fact]
    public void Registered_options_without_a_source_fail_when_resolved()
    {
        using var provider = new ServiceCollection()
            .AddSingleton(simulator.Client)
            .AddEventGridTransport(_ => { })
            .BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IMessageTransport>());
    }

    private EventGridTransport Transport(Action<EventGridTransportOptions>? configure = null)
    {
        var options = new EventGridTransportOptions { Source = "/orders" };
        configure?.Invoke(options);
        return new EventGridTransport(simulator.Client, options);
    }

    private Task<IReadOnlyList<CloudEvent>> DeliveriesAsync(string subscription, params OutboxMessage[] messages) =>
        simulator.DeliveriesAsync(subscription, [.. messages.Select(m => m.Id)], messages.Length, DeliveryTimeout, Token);

    private static OutboxMessage Message(string type, string? orderingKey = null) => new(Guid.CreateVersion7(), type, "{}", Now, orderingKey);
}
