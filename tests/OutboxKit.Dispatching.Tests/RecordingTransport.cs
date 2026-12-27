namespace OutboxKit.Dispatching.Tests;

internal sealed class RecordingTransport : IMessageTransport
{
    private readonly Dictionary<Guid, int> _failuresLeft = [];
    private Exception _failure = new HttpRequestException("broker unavailable");

    public List<Guid> Sent { get; } = [];

    public void FailOn(OutboxMessage message, int times = int.MaxValue, Exception? with = null)
    {
        _failuresLeft[message.Id] = times;
        _failure = with ?? _failure;
    }

    public Task SendAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        if (_failuresLeft.TryGetValue(message.Id, out var left) && left > 0)
        {
            _failuresLeft[message.Id] = left - 1;
            throw _failure;
        }

        Sent.Add(message.Id);
        return Task.CompletedTask;
    }
}
