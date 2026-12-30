using Azure.Messaging;
using OutboxKit.Tests.Transports.Contract;

namespace OutboxKit.AzureEventGrid.Tests;

[Collection(SharedEventGridSimulator.Name)]
public sealed class EventGridTransportContract(EventGridSimulator simulator) : TransportContract
{
    private static readonly TimeSpan ReceiveTimeout = TimeSpan.FromSeconds(10);

    protected override bool KeepsSendOrder => false;

    protected override Task<IMessageTransport> CreateTransportAsync() =>
        Task.FromResult<IMessageTransport>(new EventGridTransport(simulator.Client, new EventGridTransportOptions { Source = "/contract" }));

    // a topic is a host name, so a missing one is a name that doesn't resolve
    protected override Task<IMessageTransport> CreateTransportForMissingDestinationAsync() =>
        Task.FromResult<IMessageTransport>(new EventGridTransport(
            simulator.ClientFor(new Uri("https://missing.invalid/api/events")),
            new EventGridTransportOptions { Source = "/contract", SendTimeout = TimeSpan.FromSeconds(5) }));

    protected override async Task<IReadOnlyList<ReceivedMessage>> ReceiveAsync(IReadOnlyCollection<Guid> ids, Guid? stopAfter = null)
    {
        Guid[] awaited = stopAfter is { } stop ? [stop] : [.. ids];
        await simulator.DeliveriesAsync(EventGridSimulator.Everything, awaited, awaited.Length, ReceiveTimeout, Token);

        var received = await simulator.DeliveriesAsync(EventGridSimulator.Everything, ids, 0, TimeSpan.Zero, Token);
        return [.. received.Select(e => new ReceivedMessage(
            e.Id, e.Type, e.Data!.ToString(), Attribute(e, EventGridTransport.OrderingKeyAttribute), Attribute(e, OutboxTracing.TraceParentHeader)))];
    }

    private static string? Attribute(CloudEvent received, string name) =>
        received.ExtensionAttributes.TryGetValue(name, out var value) ? (string)value : null;
}
