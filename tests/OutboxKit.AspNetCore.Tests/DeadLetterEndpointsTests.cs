using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using OutboxKit.AspNetCore;

namespace OutboxKit.AspNetCore.Tests;

public sealed class DeadLetterEndpointsTests : IAsyncLifetime
{
    private static readonly DateTimeOffset Now = new(2026, 12, 17, 20, 0, 0, TimeSpan.Zero);

    private readonly DeadLetterStore _store = new();
    private WebApplication _app = null!;
    private HttpClient _client = null!;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.UseTestServer();

        // registered only as the store, so the endpoints have to find the dead letters through it
        builder.Services.AddSingleton<IOutboxStore>(_store);
        _app = builder.Build();
        _app.MapOutboxDeadLetters();
        await _app.StartAsync(Token);
        _client = _app.GetTestClient();
    }

    public async ValueTask DisposeAsync()
    {
        _client.Dispose();
        await _app.DisposeAsync();
    }

    [Fact]
    public async Task The_list_returns_the_dead_letters_and_takes_fifty_unless_asked()
    {
        var parked = _store.Park("schema mismatch");

        var listed = await _client.GetFromJsonAsync<DeadLetteredMessage[]>("/outbox/dead-letters", Token);

        Assert.Equal([parked], listed!);
        Assert.Equal(DeadLetterEndpoints.DefaultLimit, _store.LastLimit);
    }

    [Fact]
    public async Task The_list_passes_the_limit_it_was_given()
    {
        await _client.GetFromJsonAsync<DeadLetteredMessage[]>("/outbox/dead-letters?limit=5", Token);

        Assert.Equal(5, _store.LastLimit);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(DeadLetterEndpoints.MaxLimit + 1)]
    public async Task A_limit_out_of_range_is_a_bad_request(int limit)
    {
        var response = await _client.GetAsync(new Uri($"/outbox/dead-letters?limit={limit}", UriKind.Relative), Token);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Null(_store.LastLimit);
    }

    [Fact]
    public async Task Retrying_a_dead_letter_puts_it_back_and_answers_no_content()
    {
        var parked = _store.Park("broker rejected it");

        var response = await _client.PostAsync(new Uri($"/outbox/dead-letters/{parked.Id}/retry", UriKind.Relative), null, Token);

        Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);
        Assert.Equal([parked.Id], _store.Retried);
    }

    [Fact]
    public async Task Discarding_a_dead_letter_deletes_it_and_answers_no_content()
    {
        var parked = _store.Park("broker rejected it");

        var response = await _client.DeleteAsync(new Uri($"/outbox/dead-letters/{parked.Id}", UriKind.Relative), Token);

        Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);
        Assert.Empty(await _store.ListDeadLetteredAsync(10, Token));
    }

    [Fact]
    public async Task Retry_and_discard_of_an_unknown_id_are_not_found()
    {
        var id = Guid.CreateVersion7();

        var retry = await _client.PostAsync(new Uri($"/outbox/dead-letters/{id}/retry", UriKind.Relative), null, Token);
        var discard = await _client.DeleteAsync(new Uri($"/outbox/dead-letters/{id}", UriKind.Relative), Token);

        Assert.Equal((HttpStatusCode.NotFound, HttpStatusCode.NotFound), (retry.StatusCode, discard.StatusCode));
    }

    private sealed class DeadLetterStore : IOutboxStore, IOutboxDeadLetters
    {
        private readonly List<DeadLetteredMessage> _parked = [];

        public int? LastLimit { get; private set; }

        public List<Guid> Retried { get; } = [];

        public DeadLetteredMessage Park(string error)
        {
            var message = new DeadLetteredMessage(
                Guid.CreateVersion7(), "orders.placed", """{"id":42}""", "order-42", Now.AddMinutes(-5), Now, 5, error);
            _parked.Add(message);
            return message;
        }

        public Task<IReadOnlyList<DeadLetteredMessage>> ListDeadLetteredAsync(int limit, CancellationToken cancellationToken)
        {
            LastLimit = limit;
            return Task.FromResult<IReadOnlyList<DeadLetteredMessage>>([.. _parked.Take(limit)]);
        }

        public Task<bool> RetryDeadLetteredAsync(Guid id, CancellationToken cancellationToken)
        {
            var removed = _parked.RemoveAll(m => m.Id == id) == 1;
            if (removed)
            {
                Retried.Add(id);
            }

            return Task.FromResult(removed);
        }

        public Task<bool> DiscardDeadLetteredAsync(Guid id, CancellationToken cancellationToken) =>
            Task.FromResult(_parked.RemoveAll(m => m.Id == id) == 1);

        public Task<IReadOnlyList<OutboxMessage>> ClaimAsync(
            int batchSize, DateTimeOffset now, DateTimeOffset claimedUntil, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task MarkDispatchedAsync(OutboxMessage message, DateTimeOffset dispatchedAt, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task MarkFailedAsync(OutboxMessage message, DateTimeOffset retryAt, string reason, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task MarkDeadLetteredAsync(
            OutboxMessage message, DateTimeOffset deadLetteredAt, string reason, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
