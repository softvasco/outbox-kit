using Npgsql;
using OutboxKit.Inbox;
using OutboxKit.Sample.Billing;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);

var dataSource = NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("billing")
    ?? throw new InvalidOperationException("ConnectionStrings:billing is missing."));
var rabbitMq = await new ConnectionFactory
{
    Uri = new Uri(builder.Configuration.GetConnectionString("rabbitmq")
        ?? throw new InvalidOperationException("ConnectionStrings:rabbitmq is missing.")),
}.CreateConnectionAsync();

builder.Services.AddSingleton(dataSource);
builder.Services.AddSingleton(rabbitMq);
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<IInbox>(provider => new PostgreSqlInbox(new InboxTable(), provider.GetRequiredService<TimeProvider>()));
builder.Services.AddSingleton<InvoiceOrders>();
builder.Services.AddHostedService<OrdersConsumer>();
builder.Services.AddHealthChecks();

var app = builder.Build();

await Schema.CreateAsync(dataSource, app.Lifetime.ApplicationStopping);

app.MapHealthChecks("/health");
app.MapGet("/invoices", InvoiceOrders.ListAsync);

await app.RunAsync();
