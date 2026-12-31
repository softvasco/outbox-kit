using Npgsql;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using OutboxKit;
using OutboxKit.AspNetCore;
using OutboxKit.RabbitMQ;
using OutboxKit.Sample.Contracts;
using OutboxKit.Sample.OrdersApi;
using OutboxKit.Stores;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);

var dataSource = NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("orders")
    ?? throw new InvalidOperationException("ConnectionStrings:orders is missing."));
var rabbitMq = await new ConnectionFactory
{
    Uri = new Uri(builder.Configuration.GetConnectionString("rabbitmq")
        ?? throw new InvalidOperationException("ConnectionStrings:rabbitmq is missing.")),
}.CreateConnectionAsync();

builder.Services.AddSingleton(dataSource);
builder.Services.AddSingleton(rabbitMq);
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton(new OutboxTable());
builder.Services.AddSingleton(new MessageTypeRegistry([MessageTypeRegistration.For<OrderPlaced>(OrderPlaced.Name)]));
builder.Services.AddSingleton<IMessageSerializer, JsonMessageSerializer>();
builder.Services.AddSingleton<OutboxMessageFactory>();
builder.Services.AddSingleton<IOutbox, AdoNetOutbox>();
builder.Services.AddSingleton<IOutboxStore>(provider => new PostgreSqlOutboxStore(dataSource, provider.GetRequiredService<OutboxTable>()));
builder.Services.AddRabbitMqTransport(o => o.Exchange = Topology.Exchange);
builder.Services.AddOutboxDispatcher(o =>
{
    o.PollingInterval = TimeSpan.FromMilliseconds(500);
    o.MarkBatchSize = 10; // a crash resends up to ten, and billing's inbox skips them
    builder.Configuration.GetSection("Outbox").Bind(o);
});
builder.Services.AddOutboxBacklogMetrics(o => o.Interval = TimeSpan.FromSeconds(5));
builder.Services.AddHealthChecks().AddOutboxDispatcher().AddOutboxBacklog(maxAge: TimeSpan.FromMinutes(1));
builder.Services.AddProblemDetails();

// Aspire passes the OTLP endpoint in the environment, so traces and metrics reach its dashboard
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource(OutboxTracing.SourceName).AddAspNetCoreInstrumentation())
    .WithMetrics(metrics => metrics.AddMeter(OutboxMetrics.MeterName))
    .UseOtlpExporter();

var app = builder.Build();

await Schema.CreateAsync(dataSource, app.Lifetime.ApplicationStopping);
await using (var channel = await rabbitMq.CreateChannelAsync())
{
    await Topology.DeclareAsync(channel, app.Lifetime.ApplicationStopping);
}

app.MapHealthChecks("/health");
app.MapPost("/orders", PlaceOrder.HandleAsync);

// left open to keep the sample short; a real service puts these behind an admin policy
app.MapOutboxDeadLetters();

await app.RunAsync();
