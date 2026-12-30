using Azure.Messaging;
using Azure.Messaging.EventGrid;

namespace OutboxKit.AzureEventGrid;

/// <summary>
/// Publishes outbox messages to an Azure Event Grid custom topic as CloudEvents. The topic's input schema has to be
/// CloudEvents 1.0. The outbox id is the event id, and the payload has to be JSON.
/// </summary>
public sealed class EventGridTransport : IMessageTransport
{
    // CloudEvents' own name for it, and extension names can't have dashes
    public const string OrderingKeyAttribute = "partitionkey";

    private readonly EventGridPublisherClient _client;
    private readonly EventGridTransportOptions _options;

    public EventGridTransport(EventGridPublisherClient client, EventGridTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);

        options.Validate();
        _client = client;
        _options = options;
    }

    public async Task SendAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        var outgoing = ToCloudEvent(message);

        // the client retries on its own, and each try can take far longer than a claim lasts
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(_options.SendTimeout);
        await _client.SendEventAsync(outgoing, timeout.Token);
    }

    private CloudEvent ToCloudEvent(OutboxMessage message)
    {
        var outgoing = new CloudEvent(
            _options.Source, message.Type, BinaryData.FromString(message.Payload), "application/json", CloudEventDataFormat.Json)
        {
            Id = message.Id.ToString(),
            Time = message.CreatedAt,
            Subject = _options.Subject(message),
        };

        if (message.OrderingKey is not null)
        {
            outgoing.ExtensionAttributes[OrderingKeyAttribute] = message.OrderingKey;
        }

        if (OutboxTracing.TraceParentToSend(message) is { } traceParent)
        {
            outgoing.ExtensionAttributes[OutboxTracing.TraceParentHeader] = traceParent;
        }

        return outgoing;
    }
}
