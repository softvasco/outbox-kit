using System.Diagnostics;
using Microsoft.Extensions.Time.Testing;

namespace OutboxKit.Tests;

public class OutboxMessageFactoryTests
{
    private interface IOrderEvent;

    private sealed record OrderPlaced(int OrderId) : IOrderEvent;

    private sealed record OrderShipped(int OrderId);

    private static readonly DateTimeOffset Now = new(2026, 11, 2, 20, 45, 0, TimeSpan.Zero);

    private readonly FakeTimeProvider _time = new(Now);
    private readonly OutboxMessageFactory _factory;

    public OutboxMessageFactoryTests()
    {
        var registry = new MessageTypeRegistry([MessageTypeRegistration.For<OrderPlaced>("orders.placed")]);
        _factory = new OutboxMessageFactory(registry, new JsonMessageSerializer(), _time);
    }

    [Fact]
    public void Stores_the_registered_name_and_the_serialized_payload()
    {
        var message = _factory.Create(new OrderPlaced(42), "order-42");

        Assert.Equal("orders.placed", message.Type);
        Assert.Equal("""{"orderId":42}""", message.Payload);
        Assert.Equal("order-42", message.OrderingKey);
    }

    [Fact]
    public void Keeps_the_trace_parent_of_the_current_span()
    {
        using var span = new Activity("place order").SetIdFormat(ActivityIdFormat.W3C).Start();

        var message = _factory.Create(new OrderPlaced(42));

        Assert.Equal(span.Id, message.TraceParent);
    }

    [Fact]
    public void Has_no_trace_parent_outside_a_span_or_under_a_hierarchical_id()
    {
        var outside = _factory.Create(new OrderPlaced(1));
        using var span = new Activity("legacy").SetIdFormat(ActivityIdFormat.Hierarchical).Start();
        var hierarchical = _factory.Create(new OrderPlaced(2));

        Assert.Null(outside.TraceParent);
        Assert.Null(hierarchical.TraceParent);
    }

    [Fact]
    public void Takes_the_time_from_the_time_provider()
    {
        var message = _factory.Create(new OrderPlaced(42));

        Assert.Equal(Now, message.CreatedAt);
    }

    [Fact]
    public void Messages_created_at_the_same_instant_get_increasing_times_a_microsecond_apart()
    {
        var times = Enumerable.Range(0, 3).Select(i => _factory.Create(new OrderPlaced(i)).CreatedAt).ToList();

        Assert.Equal([Now, Now.AddMicroseconds(1), Now.AddMicroseconds(2)], times);
    }

    [Fact]
    public void A_clock_that_steps_back_never_makes_a_message_older_than_the_one_before()
    {
        var clock = new SettableClock { Now = Now };
        var factory = new OutboxMessageFactory(
            new MessageTypeRegistry([MessageTypeRegistration.For<OrderPlaced>("orders.placed")]), new JsonMessageSerializer(), clock);
        var first = factory.Create(new OrderPlaced(1));
        clock.Now = Now.AddSeconds(-5);

        var second = factory.Create(new OrderPlaced(2));

        Assert.Equal(first.CreatedAt.AddMicroseconds(1), second.CreatedAt);
    }

    [Fact]
    public void Times_are_cut_to_whole_microseconds_so_the_database_keeps_them_as_they_are()
    {
        _time.SetUtcNow(Now.AddTicks(7));

        Assert.Equal(Now, _factory.Create(new OrderPlaced(1)).CreatedAt);
    }

    [Fact]
    public void Ids_are_version_7_and_sort_by_creation_time()
    {
        var first = _factory.Create(new OrderPlaced(1));
        _time.Advance(TimeSpan.FromMilliseconds(5));
        var second = _factory.Create(new OrderPlaced(2));

        Assert.Equal(7, first.Id.Version);
        Assert.True(first.Id.CompareTo(second.Id) < 0);
    }

    [Fact]
    public void Looks_up_the_runtime_type_when_passed_an_interface()
    {
        IOrderEvent orderEvent = new OrderPlaced(7);

        var message = _factory.Create(orderEvent);

        Assert.Equal("orders.placed", message.Type);
        Assert.Equal("""{"orderId":7}""", message.Payload);
    }

    [Fact]
    public void Unregistered_messages_are_rejected()
    {
        Assert.Throws<UnknownMessageTypeException>(() => _factory.Create(new OrderShipped(42)));
    }

    // FakeTimeProvider refuses to go back, and a system clock can (NTP, a VM resumed from a snapshot)
    private sealed class SettableClock : TimeProvider
    {
        public DateTimeOffset Now { get; set; }

        public override DateTimeOffset GetUtcNow() => Now;
    }
}
