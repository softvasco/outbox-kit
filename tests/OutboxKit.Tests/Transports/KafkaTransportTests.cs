using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using OutboxKit.Kafka;
using Testcontainers.Kafka;

namespace OutboxKit.Tests.Transports;

public sealed class KafkaBroker : IAsyncLifetime
{
    private readonly KafkaContainer _container = new KafkaBuilder("confluentinc/cp-kafka:7.9.0").Build();

    public string BootstrapServers => _container.GetBootstrapAddress();

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    /// <summary>A fresh single-partition topic, so everything sent to it keeps one order.</summary>
    public async Task<string> CreateTopicAsync(int partitions = 1)
    {
        var topic = $"outbox-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        return topic;
    }

    public KafkaTransportOptions Options(string topic, TimeSpan? sendTimeout = null) => new()
    {
        Producer = new ProducerConfig { BootstrapServers = BootstrapServers },
        Topic = _ => topic,
        SendTimeout = sendTimeout ?? TimeSpan.FromSeconds(10),
    };

    /// <summary>Records on the topic from the start, until count arrived, stop matched or the deadline passed.</summary>
    public IReadOnlyList<ConsumeResult<string?, string>> Consume(string topic, int count, TimeSpan timeout, Func<ConsumeResult<string?, string>, bool>? stop = null)
    {
        using var consumer = new ConsumerBuilder<string?, string>(new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = $"test-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        consumer.Subscribe(topic);

        var records = new List<ConsumeResult<string?, string>>();
        var deadline = DateTime.UtcNow + timeout;
        while (records.Count < count && DateTime.UtcNow < deadline && (stop is null || records.Count == 0 || !stop(records[^1])))
        {
            if (consumer.Consume(TimeSpan.FromMilliseconds(250)) is { IsPartitionEOF: false } record)
            {
                records.Add(record);
            }
        }

        consumer.Close();
        return records;
    }
}

public sealed class KafkaTransportTests(KafkaBroker broker) : IClassFixture<KafkaBroker>
{
    private static readonly DateTimeOffset Now = new(2026, 12, 7, 22, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan ReceiveTimeout = TimeSpan.FromSeconds(15);

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_sent_record_is_keyed_by_the_ordering_key_and_carries_the_outbox_headers()
    {
        var topic = await broker.CreateTopicAsync();
        using var transport = new KafkaTransport(broker.Options(topic));
        var message = new OutboxMessage(Guid.CreateVersion7(), "orders.placed", """{"orderId":42}""", Now, orderingKey: "order-42");

        await transport.SendAsync(message, Token);

        var record = Assert.Single(broker.Consume(topic, 1, ReceiveTimeout));
        Assert.Equal("order-42", record.Message.Key);
        Assert.Equal(message.Payload, record.Message.Value);
        Assert.Equal(Now.ToUnixTimeMilliseconds(), record.Message.Timestamp.UnixTimestampMs);
        Assert.Equal(message.Id.ToString(), Header(record, KafkaTransport.MessageIdHeader));
        Assert.Equal("orders.placed", Header(record, KafkaTransport.TypeHeader));
        Assert.Equal("application/json", Header(record, KafkaTransport.ContentTypeHeader));
    }

    [Fact]
    public async Task One_ordering_key_stays_on_one_partition()
    {
        var topic = await broker.CreateTopicAsync(partitions: 6);
        using var transport = new KafkaTransport(broker.Options(topic));

        for (var i = 0; i < 10; i++)
        {
            await transport.SendAsync(new OutboxMessage(Guid.CreateVersion7(), $"orders.step{i}", "{}", Now, orderingKey: "order-7"), Token);
        }

        var records = broker.Consume(topic, 10, ReceiveTimeout);
        Assert.Equal(10, records.Count);
        Assert.Single(records.Select(r => r.Partition.Value).Distinct());
        Assert.Equal(Enumerable.Range(0, 10).Select(i => $"orders.step{i}"), records.Select(r => Header(r, KafkaTransport.TypeHeader)));
    }

    [Fact]
    public void Options_without_a_topic_are_rejected()
    {
        var options = new KafkaTransportOptions { Producer = new ProducerConfig { BootstrapServers = broker.BootstrapServers } };

        Assert.Throws<ArgumentNullException>(() => new KafkaTransport(options));
    }

    [Fact]
    public void Options_without_bootstrap_servers_are_rejected()
    {
        Assert.Throws<ArgumentNullException>(() => new KafkaTransport(new KafkaTransportOptions { Topic = _ => "orders" }));
    }

    [Fact]
    public void The_registration_fails_on_start_when_the_options_are_incomplete()
    {
        var services = new ServiceCollection().AddKafkaTransport(options => options.Topic = _ => "orders");
        using var provider = services.BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<KafkaTransportOptions>>().Value);
    }

    [Fact]
    public async Task The_registration_produces_through_the_configured_broker()
    {
        var topic = await broker.CreateTopicAsync();
        var services = new ServiceCollection().AddKafkaTransport(options =>
        {
            options.Producer.BootstrapServers = broker.BootstrapServers;
            options.Topic = _ => topic;
        });
        await using var provider = services.BuildServiceProvider();
        var message = new OutboxMessage(Guid.CreateVersion7(), "orders.placed", "{}", Now);

        await provider.GetRequiredService<IMessageTransport>().SendAsync(message, Token);

        Assert.Equal(message.Id.ToString(), Header(Assert.Single(broker.Consume(topic, 1, ReceiveTimeout)), KafkaTransport.MessageIdHeader));
    }

    private static string Header(ConsumeResult<string?, string> record, string name) =>
        Encoding.UTF8.GetString(record.Message.Headers.GetLastBytes(name));
}
