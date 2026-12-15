using System.Diagnostics;
using System.Text;
using System.Text.Json;
using OutboxKit;
using OutboxKit.Sample.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace OutboxKit.Sample.Billing;

internal sealed partial class OrdersConsumer(IConnection connection, InvoiceOrders invoices, ILogger<OrdersConsumer> logger) : BackgroundService
{
    private const string Queue = "billing.orders-placed";
    private const ushort Prefetch = 10;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
        await Topology.DeclareAsync(channel, stoppingToken);
        await channel.QueueDeclareAsync(Queue, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await channel.QueueBindAsync(Queue, Topology.Exchange, OrderPlaced.Name, cancellationToken: stoppingToken);
        await channel.BasicQosAsync(0, Prefetch, global: false, stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, delivery) =>
        {
            // the relay sets the outbox id as MessageId; without it the inbox can't tell a repeat
            if (delivery.BasicProperties.MessageId is not { Length: > 0 } messageId)
            {
                LogNoMessageId(delivery.DeliveryTag);
                await channel.BasicRejectAsync(delivery.DeliveryTag, requeue: false, stoppingToken);
                return;
            }

            using var span = OutboxTracing.StartProcess(OrderPlaced.Name, messageId, TraceParent(delivery.BasicProperties));
            try
            {
                var order = JsonSerializer.Deserialize<OrderPlaced>(delivery.Body.Span, JsonSerializerOptions.Web)
                    ?? throw new JsonException("The message body is null.");
                var ran = await invoices.HandleAsync(messageId, order, stoppingToken);
                if (!ran)
                {
                    LogDuplicate(messageId);
                }

                // ack only after the commit: a crash before this line redelivers, and the inbox skips the repeat
                await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stoppingToken);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                span?.SetStatus(ActivityStatusCode.Error, exception.Message);
                LogFailed(exception, messageId);
                await channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: true, stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(Queue, autoAck: false, consumer, stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    // RabbitMQ hands string headers back as bytes
    private static string? TraceParent(IReadOnlyBasicProperties properties) =>
        properties.Headers?.TryGetValue(OutboxTracing.TraceParentHeader, out var value) == true && value is byte[] bytes
            ? Encoding.UTF8.GetString(bytes)
            : null;

    [LoggerMessage(1, LogLevel.Information, "Message {MessageId} was already handled, skipped")]
    private partial void LogDuplicate(string messageId);

    [LoggerMessage(2, LogLevel.Warning, "Handling message {MessageId} failed, requeued")]
    private partial void LogFailed(Exception exception, string messageId);

    [LoggerMessage(3, LogLevel.Error, "Delivery {DeliveryTag} has no message id, rejected")]
    private partial void LogNoMessageId(ulong deliveryTag);
}
