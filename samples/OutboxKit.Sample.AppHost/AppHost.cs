var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres");
var orders = postgres.AddDatabase("orders");
var billing = postgres.AddDatabase("billing");
var rabbitMq = builder.AddRabbitMQ("rabbitmq").WithManagementPlugin();

builder.AddDotnetProject("orders-api", "../OutboxKit.Sample.OrdersApi/OutboxKit.Sample.OrdersApi.csproj")
    .WithReference(orders)
    .WithReference(rabbitMq)
    .WaitFor(orders)
    .WaitFor(rabbitMq)
    .WithHttpHealthCheck("/health");

builder.AddDotnetProject("billing-consumer", "../OutboxKit.Sample.Billing/OutboxKit.Sample.Billing.csproj")
    .WithReference(billing)
    .WithReference(rabbitMq)
    .WaitFor(billing)
    .WaitFor(rabbitMq)
    .WithHttpHealthCheck("/health");

await builder.Build().RunAsync();
