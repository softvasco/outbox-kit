var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres");
var orders = postgres.AddDatabase("orders");
var billing = postgres.AddDatabase("billing");
var rabbitMq = builder.AddRabbitMQ("rabbitmq").WithManagementPlugin();

builder.AddProject<Projects.OutboxKit_Sample_OrdersApi>("orders-api")
    .WithReference(orders)
    .WithReference(rabbitMq)
    .WaitFor(orders)
    .WaitFor(rabbitMq)
    .WithHttpHealthCheck("/health");

builder.AddProject<Projects.OutboxKit_Sample_Billing>("billing-consumer")
    .WithReference(billing)
    .WithReference(rabbitMq)
    .WaitFor(billing)
    .WaitFor(rabbitMq)
    .WithHttpHealthCheck("/health");

await builder.Build().RunAsync();
