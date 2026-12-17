using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace OutboxKit.AspNetCore;

public static class DeadLetterEndpoints
{
    public const int DefaultLimit = 50;
    public const int MaxLimit = 500;

    /// <summary>
    /// Maps GET <c>{prefix}</c>, POST <c>{prefix}/{id}/retry</c> and DELETE <c>{prefix}/{id}</c>. They change what gets
    /// sent, so protect the returned group, for example with <c>RequireAuthorization</c>. The registered
    /// <see cref="IOutboxStore"/> must also be an <see cref="IOutboxDeadLetters"/> unless you register one yourself.
    /// </summary>
    public static RouteGroupBuilder MapOutboxDeadLetters(this IEndpointRouteBuilder endpoints, string prefix = "/outbox/dead-letters")
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        var group = endpoints.MapGroup(prefix).WithTags("Outbox");

        group.MapGet("/", async Task<IResult> (HttpContext http, int? limit, CancellationToken cancellationToken) =>
        {
            var take = limit ?? DefaultLimit;
            if (take is < 1 or > MaxLimit)
            {
                return TypedResults.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["limit"] = [$"Pass a limit between 1 and {MaxLimit}."],
                });
            }

            return TypedResults.Ok(await DeadLetters(http).ListDeadLetteredAsync(take, cancellationToken));
        });

        group.MapPost("/{id:guid}/retry", async Task<IResult> (HttpContext http, Guid id, CancellationToken cancellationToken) =>
            await DeadLetters(http).RetryDeadLetteredAsync(id, cancellationToken) ? TypedResults.NoContent() : TypedResults.NotFound());

        group.MapDelete("/{id:guid}", async Task<IResult> (HttpContext http, Guid id, CancellationToken cancellationToken) =>
            await DeadLetters(http).DiscardDeadLetteredAsync(id, cancellationToken) ? TypedResults.NoContent() : TypedResults.NotFound());

        return group;
    }

    private static IOutboxDeadLetters DeadLetters(HttpContext http)
    {
        var services = http.RequestServices;
        return services.GetService<IOutboxDeadLetters>()
            ?? services.GetService<IOutboxStore>() as IOutboxDeadLetters
            ?? throw new InvalidOperationException("The outbox store can't manage dead letters. Register an IOutboxDeadLetters.");
    }
}
