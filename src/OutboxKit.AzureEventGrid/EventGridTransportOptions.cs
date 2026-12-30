namespace OutboxKit.AzureEventGrid;

public sealed class EventGridTransportOptions
{
    /// <summary>The CloudEvents source: a URI, absolute or relative, that names the service the events come from.</summary>
    public string Source { get; set; } = string.Empty;

    /// <summary>
    /// The CloudEvents subject, which subscriptions can filter by prefix and suffix. The ordering key by default. Null
    /// leaves it out.
    /// </summary>
    public Func<OutboxMessage, string?> Subject { get; set; } = message => message.OrderingKey;

    /// <summary>
    /// How long a publish may take, retries included, before it counts as failed. Keep it well under the dispatcher's
    /// ClaimDuration, or a slow publish can land after another relay has sent the message again.
    /// </summary>
    public TimeSpan SendTimeout { get; set; } = TimeSpan.FromSeconds(10);

    internal bool IsValid => IsUri(Source) && Subject is not null && SendTimeout > TimeSpan.Zero;

    internal void Validate()
    {
        if (!IsUri(Source))
        {
            throw new ArgumentException($"'{Source}' isn't a URI.", nameof(Source));
        }

        ArgumentNullException.ThrowIfNull(Subject);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(SendTimeout, TimeSpan.Zero, nameof(SendTimeout));
    }

    private static bool IsUri(string? source) =>
        !string.IsNullOrWhiteSpace(source) && Uri.IsWellFormedUriString(source, UriKind.RelativeOrAbsolute);
}
