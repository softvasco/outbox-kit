namespace OutboxKit.Tests.Stores;

public abstract partial class OutboxStoreContract
{
    [Fact]
    public async Task Dead_letters_are_listed_oldest_first_with_why_they_failed()
    {
        await Insert(Now.AddMinutes(-3));
        await Insert(Now.AddMinutes(-2), "order-7");
        await Insert(Now.AddMinutes(-1));
        var claimed = await _store.ClaimAsync(10, Now, Now + Claim, Token);
        await _store.MarkDeadLetteredAsync(claimed[1], Now.AddSeconds(1), "schema mismatch", Token);
        await _store.MarkDeadLetteredAsync(claimed[0], Now.AddSeconds(2), "payload rejected", Token);
        await _store.MarkDispatchedAsync(claimed[2], Now, Token);

        var listed = await _store.ListDeadLetteredAsync(10, Token);

        Assert.Equal(
            [
                new DeadLetteredMessage(
                    claimed[1].Id, "orders.placed", "{}", "order-7", Now.AddMinutes(-2), Now.AddSeconds(1), 1, "schema mismatch"),
                new DeadLetteredMessage(
                    claimed[0].Id, "orders.placed", "{}", null, Now.AddMinutes(-3), Now.AddSeconds(2), 1, "payload rejected"),
            ],
            listed);
    }

    [Fact]
    public async Task The_dead_letter_list_stops_at_the_limit()
    {
        for (var i = 0; i < 3; i++)
        {
            await Insert(Now.AddMinutes(-i));
        }

        foreach (var message in await _store.ClaimAsync(10, Now, Now + Claim, Token))
        {
            await _store.MarkDeadLetteredAsync(message, Now, "payload rejected", Token);
        }

        Assert.Equal(2, (await _store.ListDeadLetteredAsync(2, Token)).Count);
    }

    [Fact]
    public async Task A_retried_dead_letter_is_claimed_again_with_its_attempts_reset()
    {
        await Insert(Now);
        var parked = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));
        await _store.MarkDeadLetteredAsync(parked, Now, "payload rejected", Token);

        var retried = await _store.RetryDeadLetteredAsync(parked.Id, Token);

        Assert.True(retried);
        Assert.Empty(await _store.ListDeadLetteredAsync(10, Token));
        var again = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));
        Assert.Equal((parked.Id, 0), (again.Id, again.Attempts));
        Assert.Equal("payload rejected", await LastError(parked.Id));
    }

    [Fact]
    public async Task A_discarded_dead_letter_is_gone()
    {
        await Insert(Now);
        var parked = Assert.Single(await _store.ClaimAsync(10, Now, Now + Claim, Token));
        await _store.MarkDeadLetteredAsync(parked, Now, "payload rejected", Token);

        var discarded = await _store.DiscardDeadLetteredAsync(parked.Id, Token);

        Assert.True(discarded);
        Assert.False(await Exists(parked.Id));
    }

    [Fact]
    public async Task Retry_and_discard_leave_messages_that_are_not_dead_lettered_alone()
    {
        var pending = await Insert(Now);

        var retried = await _store.RetryDeadLetteredAsync(pending, Token);
        var discarded = await _store.DiscardDeadLetteredAsync(pending, Token);
        var unknown = await _store.DiscardDeadLetteredAsync(Guid.CreateVersion7(), Token);

        Assert.Equal((false, false, false), (retried, discarded, unknown));
        Assert.Equal([pending], (await _store.ClaimAsync(10, Now, Now + Claim, Token)).Select(m => m.Id));
    }
}
