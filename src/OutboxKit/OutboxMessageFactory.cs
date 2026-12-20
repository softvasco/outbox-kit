using System.Diagnostics;

namespace OutboxKit;

/// <summary>
/// Turns an application message into an <see cref="OutboxMessage"/> ready to be saved. Messages from one factory
/// get strictly increasing creation times, so they keep their order per key; register it once per process.
/// </summary>
public sealed class OutboxMessageFactory
{
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _gate = new();
    private DateTimeOffset _lastCreatedAt = DateTimeOffset.MinValue;

    public OutboxMessageFactory(MessageTypeRegistry registry, IMessageSerializer serializer, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(timeProvider);

        _registry = registry;
        _serializer = serializer;
        _timeProvider = timeProvider;
    }

    public OutboxMessage Create(object message, string? orderingKey = null)
    {
        ArgumentNullException.ThrowIfNull(message);

        // the runtime type, so a message passed as a base type or interface still finds its registration
        var type = message.GetType();
        var name = _registry.GetName(type);
        var createdAt = NextCreatedAt();

        // version 7 ids sort by creation time, which keeps inserts at the end of the primary key index
        return new OutboxMessage(
            Guid.CreateVersion7(createdAt), name, _serializer.Serialize(message, type), createdAt, orderingKey,
            traceParent: CurrentTraceParent());
    }

    // the claim orders by created_at, then by id, whose low bits are random; so two messages that read the same
    // time could go out swapped. PostgreSQL keeps microseconds, so each message gets at least one more than the last.
    private DateTimeOffset NextCreatedAt()
    {
        var now = _timeProvider.GetUtcNow();
        var reading = now.AddTicks(-(now.Ticks % TimeSpan.TicksPerMicrosecond));
        lock (_gate)
        {
            _lastCreatedAt = reading > _lastCreatedAt ? reading : _lastCreatedAt.AddTicks(TimeSpan.TicksPerMicrosecond);
            return _lastCreatedAt;
        }
    }

    // hierarchical ids from old code have no trace id to carry, so only W3C ones are kept
    private static string? CurrentTraceParent() =>
        Activity.Current is { IdFormat: ActivityIdFormat.W3C } activity ? activity.Id : null;
}
