using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace OutboxKit.Kafka;

public static class KafkaServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="KafkaTransport"/> as the outbox transport. Unlike the other transports it owns its producer,
    /// because idempotence and acks are producer settings it can't check on one built elsewhere.
    /// </summary>
    public static IServiceCollection AddKafkaTransport(this IServiceCollection services, Action<KafkaTransportOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddOptions<KafkaTransportOptions>()
            .Configure(configure)
            .Validate(options => options.IsValid, "Producer.BootstrapServers and Topic are required, ContentType can't be empty and SendTimeout must be positive.")
            .ValidateOnStart();

        services.AddSingleton<IMessageTransport>(provider =>
            new KafkaTransport(provider.GetRequiredService<IOptions<KafkaTransportOptions>>().Value));
        return services;
    }
}
