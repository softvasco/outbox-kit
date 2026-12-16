using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace OutboxKit;

/// <summary>Moves one batch of pending messages from the store to the transport.</summary>
public sealed partial class OutboxDispatcher
{
    private readonly IOutboxStore _store;
    private readonly IMessageTransport _transport;
    private readonly TimeProvider _timeProvider;
    private readonly OutboxRetryPolicy _retry;
    private readonly ILogger _logger;
    private readonly OutboxMetrics _metrics;
    private long _lastBatchTicks;

    public OutboxDispatcher(
        IOutboxStore store,
        IMessageTransport transport,
        TimeProvider timeProvider,
        OutboxRetryPolicy? retry = null,
        ILogger<OutboxDispatcher>? logger = null,
        OutboxMetrics? metrics = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(timeProvider);

        retry ??= new OutboxRetryPolicy();
        retry.Validate();
        _store = store;
        _transport = transport;
        _timeProvider = timeProvider;
        _retry = retry;
        _logger = logger ?? NullLogger<OutboxDispatcher>.Instance;
        _metrics = metrics ?? new OutboxMetrics();
        _lastBatchTicks = timeProvider.GetUtcNow().UtcTicks;
    }

    /// <summary>When a batch last finished with no failed send (start time until then).</summary>
    public DateTimeOffset LastBatchCompletedAt => new(Volatile.Read(ref _lastBatchTicks), TimeSpan.Zero);

    /// <summary>Claims a batch, sends it in order and returns how many messages went out. A failed send stops the batch.</summary>
    public async Task<int> DispatchBatchAsync(int batchSize, TimeSpan claimDuration, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(claimDuration, TimeSpan.Zero);

        var now = _timeProvider.GetUtcNow();
        var claimedUntil = now + claimDuration;
        var batch = await _store.ClaimAsync(batchSize, now, claimedUntil, cancellationToken);

        var sent = 0;
        foreach (var message in batch)
        {
            // past the claim another relay may own the rest of the batch, and sending it here would double it
            if (_timeProvider.GetUtcNow() >= claimedUntil)
            {
                break;
            }

            using var span = OutboxTracing.StartSend(message);
            try
            {
                await _transport.SendAsync(message, cancellationToken);
            }
            catch (Exception exception) when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                span?.SetStatus(ActivityStatusCode.Error, exception.Message);
                // stopping on the first failure keeps later messages for the same key behind it
                await RecordFailureAsync(message, exception, cancellationToken);
                throw;
            }

            // marked after the send, so a crash in between sends it twice rather than never
            var sentAt = _timeProvider.GetUtcNow();
            await _store.MarkDispatchedAsync(message, sentAt, cancellationToken);
            _metrics.Sent(message, sentAt);
            sent++;
        }

        Volatile.Write(ref _lastBatchTicks, _timeProvider.GetUtcNow().UtcTicks);
        return sent;
    }

    private async Task RecordFailureAsync(OutboxMessage message, Exception exception, CancellationToken cancellationToken)
    {
        var failedAttempts = message.Attempts + 1;
        var now = _timeProvider.GetUtcNow();
        if (_retry.IsExhausted(failedAttempts))
        {
            await _store.MarkDeadLetteredAsync(message, now, exception.Message, cancellationToken);
            _metrics.DeadLettered(message);
            LogDeadLettered(exception, message.Id, message.Type, failedAttempts);
        }
        else
        {
            var retryAt = now + _retry.DelayAfter(failedAttempts);
            await _store.MarkFailedAsync(message, retryAt, exception.Message, cancellationToken);
            _metrics.Failed(message);
            LogSendFailed(exception, message.Id, message.Type, failedAttempts, retryAt);
        }
    }

    [LoggerMessage(EventId = 1, EventName = "OutboxSendFailed", Level = LogLevel.Warning,
        Message = "Sending outbox message {MessageId} ({MessageType}) failed on attempt {Attempt}; it is tried again at {RetryAt}.")]
    private partial void LogSendFailed(Exception exception, Guid messageId, string messageType, int attempt, DateTimeOffset retryAt);

    [LoggerMessage(EventId = 2, EventName = "OutboxMessageDeadLettered", Level = LogLevel.Error,
        Message = "Outbox message {MessageId} ({MessageType}) was dead-lettered after {Attempts} failed sends.")]
    private partial void LogDeadLettered(Exception exception, Guid messageId, string messageType, int attempts);
}
