using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Time.Testing;

namespace OutboxKit.Tests.Dispatching;

public sealed class OutboxTracingTests : IDisposable
{
    private const string SavedBy = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private readonly ConcurrentQueue<Activity> _spans = new();
    private readonly ActivityListener _listener;
    private readonly RecordingTransport _transport = new();
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 15, 21, 0, 0, TimeSpan.Zero));

    public OutboxTracingTests()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == OutboxTracing.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = _spans.Enqueue,
        };
        ActivitySource.AddActivityListener(_listener);
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public void Dispose() => _listener.Dispose();

    [Fact]
    public async Task Each_send_is_a_producer_span_under_the_span_that_saved_the_message()
    {
        var store = new InMemoryOutboxStore();
        var message = store.Add(traceParent: SavedBy);

        await new OutboxDispatcher(store, _transport, _time).DispatchBatchAsync(10, TimeSpan.FromSeconds(30), Token);

        var send = Assert.Single(SpansFor(message));
        Assert.Equal("send orders.placed", send.DisplayName);
        Assert.Equal(ActivityKind.Producer, send.Kind);
        Assert.Equal("0af7651916cd43dd8448eb211c80319c", send.TraceId.ToHexString());
        Assert.Equal("b7ad6b7169203331", send.ParentSpanId.ToHexString());
    }

    [Fact]
    public async Task A_failed_send_marks_its_span_as_an_error()
    {
        var store = new InMemoryOutboxStore();
        var message = store.Add(traceParent: SavedBy);
        _transport.FailOn(message);

        await Assert.ThrowsAsync<HttpRequestException>(
            () => new OutboxDispatcher(store, _transport, _time).DispatchBatchAsync(10, TimeSpan.FromSeconds(30), Token));

        var send = Assert.Single(SpansFor(message));
        Assert.Equal(ActivityStatusCode.Error, send.Status);
        Assert.Equal("broker unavailable", send.StatusDescription);
    }

    [Fact]
    public async Task Transports_send_the_send_span_when_there_is_one_and_the_saved_context_otherwise()
    {
        var store = new InMemoryOutboxStore();
        var message = store.Add(traceParent: SavedBy);
        var transport = new TraceParentTransport();

        await new OutboxDispatcher(store, transport, _time).DispatchBatchAsync(10, TimeSpan.FromSeconds(30), Token);

        Assert.Equal(SavedBy, OutboxTracing.TraceParentToSend(message));
        Assert.Equal(Assert.Single(SpansFor(message)).Id, Assert.Single(transport.Sent));
    }

    [Fact]
    public void A_consumer_span_continues_the_trace_it_arrived_with()
    {
        using var process = OutboxTracing.StartProcess("orders.placed", "42", SavedBy);

        Assert.NotNull(process);
        Assert.Equal(ActivityKind.Consumer, process.Kind);
        Assert.Equal("0af7651916cd43dd8448eb211c80319c", process.TraceId.ToHexString());
        Assert.Equal("b7ad6b7169203331", process.ParentSpanId.ToHexString());
    }

    [Fact]
    public void A_message_without_a_usable_trace_parent_starts_a_new_trace()
    {
        using var process = OutboxTracing.StartProcess("orders.placed", "42", "not a traceparent");

        Assert.NotNull(process);
        Assert.Equal(default, process.ParentSpanId);
    }

    private List<Activity> SpansFor(OutboxMessage message) =>
        [.. _spans.Where(s => Equals(s.GetTagItem("messaging.message.id"), message.Id.ToString()))];

    private sealed class TraceParentTransport : IMessageTransport
    {
        public List<string?> Sent { get; } = [];

        public Task SendAsync(OutboxMessage message, CancellationToken cancellationToken)
        {
            Sent.Add(OutboxTracing.TraceParentToSend(message));
            return Task.CompletedTask;
        }
    }
}
