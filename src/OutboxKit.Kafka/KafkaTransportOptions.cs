using Confluent.Kafka;

namespace OutboxKit.Kafka;

public sealed class KafkaTransportOptions
{
    /// <summary>Broker connection and client settings. Idempotence, acks and the delivery timeout are set by the transport.</summary>
    public ProducerConfig Producer { get; set; } = new();

    /// <summary>Picks the topic for a message. Required, since a message type is rarely a valid topic name.</summary>
    public Func<OutboxMessage, string>? Topic { get; set; }

    public string ContentType { get; set; } = "application/json";

    /// <summary>
    /// How long the producer keeps trying a message before the send counts as failed. Keep it well under the
    /// dispatcher's ClaimDuration, or a slow send can land after another relay has sent the message again.
    /// </summary>
    public TimeSpan SendTimeout { get; set; } = TimeSpan.FromSeconds(10);

    internal bool IsValid =>
        Producer is not null && !string.IsNullOrWhiteSpace(Producer.BootstrapServers) && Topic is not null
        && !string.IsNullOrWhiteSpace(ContentType) && SendTimeout > TimeSpan.Zero;

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(Producer);
        ArgumentException.ThrowIfNullOrWhiteSpace(Producer.BootstrapServers, $"{nameof(Producer)}.{nameof(ProducerConfig.BootstrapServers)}");
        ArgumentNullException.ThrowIfNull(Topic);
        ArgumentException.ThrowIfNullOrWhiteSpace(ContentType);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(SendTimeout, TimeSpan.Zero, nameof(SendTimeout));
    }
}
