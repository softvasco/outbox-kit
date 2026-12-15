using System.Globalization;
using System.Text;
using Confluent.Kafka;

namespace OutboxKit.Kafka;

/// <summary>
/// Produces outbox messages to Kafka with an idempotent producer and acks from all in-sync replicas. The ordering key
/// is the record key, so messages with one key land on one partition in the order they were sent.
/// </summary>
public sealed class KafkaTransport : IMessageTransport, IDisposable
{
    public const string MessageIdHeader = "outbox-message-id";
    public const string TypeHeader = "outbox-type";
    public const string ContentTypeHeader = "content-type";
    public const string CreatedAtHeader = "outbox-created-at";

    private readonly IProducer<string?, string> _producer;
    private readonly KafkaTransportOptions _options;
    private readonly Func<OutboxMessage, string> _topic;

    public KafkaTransport(KafkaTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.Validate();
        _options = options;
        _topic = options.Topic!;
        _producer = new ProducerBuilder<string?, string>(ProducerConfigFor(options)).Build();
    }

    public async Task SendAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        // once a record is handed to the producer it goes out whatever the token says, so check before, not during
        cancellationToken.ThrowIfCancellationRequested();

        // a failed delivery throws ProduceException, which the dispatcher counts as a failed send and retries
        await _producer.ProduceAsync(_topic(message), ToRecord(message), cancellationToken);
    }

    public void Dispose()
    {
        // whatever is still in flight gets the same budget a send would have had
        _producer.Flush(_options.SendTimeout);
        _producer.Dispose();
    }

    private static ProducerConfig ProducerConfigFor(KafkaTransportOptions options)
    {
        var config = new ProducerConfig(new Dictionary<string, string>(options.Producer))
        {
            // the producer retries on its own; without idempotence a retry after a lost ack writes the record twice
            // and can reorder it behind the next one
            EnableIdempotence = true,
            Acks = Acks.All,
            MessageTimeoutMs = (int)options.SendTimeout.TotalMilliseconds,
        };

        // a typo in a topic name should fail the send, not create a topic nobody reads
        config.AllowAutoCreateTopics ??= false;
        return config;
    }

    private Message<string?, string> ToRecord(OutboxMessage message)
    {
        var record = new Message<string?, string>
        {
            Key = message.OrderingKey,
            Value = message.Payload,
            Timestamp = new Timestamp(message.CreatedAt),
            Headers =
            [
                new Header(MessageIdHeader, Encoding.UTF8.GetBytes(message.Id.ToString())),
                new Header(TypeHeader, Encoding.UTF8.GetBytes(message.Type)),
                new Header(ContentTypeHeader, Encoding.UTF8.GetBytes(_options.ContentType)),
                new Header(CreatedAtHeader, Encoding.UTF8.GetBytes(message.CreatedAt.ToString("O", CultureInfo.InvariantCulture))),
            ],
        };

        if (OutboxTracing.TraceParentToSend(message) is { } traceParent)
        {
            record.Headers.Add(OutboxTracing.TraceParentHeader, Encoding.UTF8.GetBytes(traceParent));
        }

        return record;
    }
}
