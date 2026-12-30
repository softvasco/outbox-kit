using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using Azure;
using Azure.Core.Pipeline;
using Azure.Messaging;
using Azure.Messaging.EventGrid;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace OutboxKit.AzureEventGrid.Tests;

/// <summary>
/// A custom topic with three webhook subscriptions, all pointing back at this process. Microsoft has no Event Grid
/// emulator, so this is the community one.
/// </summary>
public sealed class EventGridSimulator : IAsyncLifetime
{
    public const string Everything = "everything";
    public const string PlacedOnly = "placed-only";
    public const string EuropeOnly = "europe-only";

    private const ushort TopicPort = 60101;
    private const string CertificatePassword = "local";

    private readonly string _key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
    private readonly X509Certificate2 _certificate = SelfSigned();
    private readonly ConcurrentQueue<Delivery> _deliveries = new();
    private readonly ConcurrentDictionary<(string Subscription, string Id), bool> _refuseOnce = new();
    private WebApplication? _webhooks;
    private IContainer? _container;

    public EventGridPublisherClient Client { get; private set; } = null!;

    public async ValueTask InitializeAsync()
    {
        var port = await StartWebhooksAsync();
        await TestcontainersSettings.ExposeHostPortsAsync(port);

        _container = new ContainerBuilder("pmcilreavy/azureeventgridsimulator:6.2.0")
            .WithPortBinding(TopicPort, assignRandomHostPort: true)
            .WithResourceMapping(_certificate.Export(X509ContentType.Pfx, CertificatePassword), "/certs/eventgrid.pfx")
            .WithResourceMapping(Config(port), "/config/appsettings.json")
            .WithEnvironment("ASPNETCORE_Kestrel__Certificates__Default__Path", "/certs/eventgrid.pfx")
            .WithEnvironment("ASPNETCORE_Kestrel__Certificates__Default__Password", CertificatePassword)
            .WithEnvironment("AEGS_ConfigFile", "/config/appsettings.json")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilExternalTcpPortIsAvailable(TopicPort))
            .Build();
        await _container.StartAsync();

        Client = ClientFor(new Uri($"https://{_container.Hostname}:{_container.GetMappedPublicPort(TopicPort)}/api/events"));
    }

    public EventGridPublisherClient ClientFor(Uri topic) => new(
        topic,
        new AzureKeyCredential(_key),
        new EventGridPublisherClientOptions { Transport = new HttpClientTransport(TrustingOnlyOurCertificate()) });

    /// <summary>Answers 500 to the next delivery of this event to one subscription.</summary>
    public void RefuseOnce(string subscription, Guid id) => _refuseOnce[(subscription, id.ToString())] = true;

    /// <summary>Deliveries of these events to one subscription, in arrival order, once there are enough or time is up.</summary>
    public async Task<IReadOnlyList<CloudEvent>> DeliveriesAsync(
        string subscription, IReadOnlyCollection<Guid> ids, int count, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var wanted = ids.Select(id => id.ToString()).ToHashSet();
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            CloudEvent[] found = [.. _deliveries.Where(d => d.Subscription == subscription && wanted.Contains(d.Event.Id)).Select(d => d.Event)];
            if (found.Length >= count || DateTime.UtcNow > deadline)
            {
                return found;
            }

            await Task.Delay(50, cancellationToken);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }

        if (_webhooks is not null)
        {
            await _webhooks.DisposeAsync();
        }

        _certificate.Dispose();
    }

    private byte[] Config(ushort port)
    {
        static object Webhook(ushort port, string name, object? filter = null) => new
        {
            name,
            endpoint = $"http://host.testcontainers.internal:{port}/{name}",
            disableValidation = true,
            filter,
        };

        string[] placed = ["orders.placed"];
        return JsonSerializer.SerializeToUtf8Bytes(new
        {
            topics = new[]
            {
                new
                {
                    name = "outbox",
                    port = TopicPort,
                    key = _key,
                    inputSchema = "CloudEventV1_0",
                    subscribers = new
                    {
                        http = new[]
                        {
                            Webhook(port, Everything),
                            Webhook(port, PlacedOnly, new { includedEventTypes = placed }),
                            Webhook(port, EuropeOnly, new { subjectBeginsWith = "eu/" }),
                        },
                    },
                },
            },
        });
    }

    private static X509Certificate2 SelfSigned()
    {
        using var rsa = RSA.Create(2048);
        var request = new CertificateRequest("CN=localhost", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
    }

    private HttpClientHandler TrustingOnlyOurCertificate() => new()
    {
        ServerCertificateCustomValidationCallback = (_, served, _, _) => served?.Thumbprint == _certificate.Thumbprint,
    };

    private async Task<ushort> StartWebhooksAsync()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://0.0.0.0:0");
        _webhooks = builder.Build();
        _webhooks.MapPost("/{subscription}", ReceiveAsync);
        await _webhooks.StartAsync();

        var address = _webhooks.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
        return (ushort)new Uri(address.Replace("0.0.0.0", "localhost", StringComparison.Ordinal)).Port;
    }

    private async Task<IResult> ReceiveAsync(string subscription, HttpRequest request)
    {
        var body = await BinaryData.FromStreamAsync(request.Body, request.HttpContext.RequestAborted);
        var received = CloudEvent.ParseMany(body);
        foreach (var delivered in received)
        {
            _deliveries.Enqueue(new Delivery(subscription, delivered));
        }

        return received.Any(e => _refuseOnce.TryRemove((subscription, e.Id), out _))
            ? Results.StatusCode((int)HttpStatusCode.InternalServerError)
            : Results.Ok();
    }

    private sealed record Delivery(string Subscription, CloudEvent Event);
}

[CollectionDefinition(Name)]
public sealed class SharedEventGridSimulator : ICollectionFixture<EventGridSimulator>
{
    public const string Name = "Event Grid simulator";
}
