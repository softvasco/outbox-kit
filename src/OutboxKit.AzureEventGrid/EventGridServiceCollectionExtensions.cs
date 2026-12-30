using Azure.Messaging.EventGrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace OutboxKit.AzureEventGrid;

public static class EventGridServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="EventGridTransport"/> as the outbox transport. It publishes through the
    /// <see cref="EventGridPublisherClient"/> registered in the container, which holds the topic and its credential.
    /// </summary>
    public static IServiceCollection AddEventGridTransport(this IServiceCollection services, Action<EventGridTransportOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddOptions<EventGridTransportOptions>()
            .Configure(configure)
            .Validate(options => options.IsValid, "Source must be a URI, Subject can't be null and SendTimeout must be positive.")
            .ValidateOnStart();

        services.AddSingleton<IMessageTransport>(provider => new EventGridTransport(
            provider.GetRequiredService<EventGridPublisherClient>(),
            provider.GetRequiredService<IOptions<EventGridTransportOptions>>().Value));
        return services;
    }
}
