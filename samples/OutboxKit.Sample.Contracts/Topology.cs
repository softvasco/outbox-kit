using RabbitMQ.Client;

namespace OutboxKit.Sample.Contracts;

public static class Topology
{
    public const string Exchange = "orders";

    // both sides declare it, so neither has to start first
    public static Task DeclareAsync(IChannel channel, CancellationToken cancellationToken) =>
        channel.ExchangeDeclareAsync(Exchange, ExchangeType.Topic, durable: true, cancellationToken: cancellationToken);
}
