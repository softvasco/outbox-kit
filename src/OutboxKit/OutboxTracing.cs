using System.Diagnostics;

namespace OutboxKit;

/// <summary>
/// Spans for sending and handling outbox messages. Add <see cref="SourceName"/> to your tracer provider to export them.
/// </summary>
public static class OutboxTracing
{
    public const string SourceName = "OutboxKit";

    /// <summary>The header transports put the trace context in, named as in W3C Trace Context.</summary>
    public const string TraceParentHeader = "traceparent";

    private static readonly ActivitySource Source = new(SourceName);

    /// <summary>
    /// The traceparent a transport should send: the send span when one is recording, otherwise the span that saved the
    /// message, so the consumer still joins the producer's trace when nobody listens to this source.
    /// </summary>
    public static string? TraceParentToSend(OutboxMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        return Activity.Current is { Source.Name: SourceName, IdFormat: ActivityIdFormat.W3C } send
            ? send.Id
            : message.TraceParent;
    }

    /// <summary>Starts a consumer span under the traceparent a message arrived with. Dispose it when the handler is done.</summary>
    public static Activity? StartProcess(string messageType, string? messageId, string? traceParent)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageType);

        ActivityContext.TryParse(traceParent, traceState: null, out var parent);
        var activity = Source.StartActivity($"process {messageType}", ActivityKind.Consumer, parent);
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.message.id", messageId);
        return activity;
    }

    internal static Activity? StartSend(OutboxMessage message)
    {
        ActivityContext.TryParse(message.TraceParent, traceState: null, out var parent);

        // a span per send rather than per batch: each message belongs to the trace of the request that saved it
        var activity = Source.StartActivity($"send {message.Type}", ActivityKind.Producer, parent);
        activity?.SetTag("messaging.operation.type", "send");
        activity?.SetTag("messaging.message.id", message.Id.ToString());
        activity?.SetTag("outbox.attempt", message.Attempts + 1);
        return activity;
    }
}
