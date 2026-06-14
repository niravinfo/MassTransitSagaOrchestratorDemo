using MassTransit;
using Scalar.AspNetCore;
using Serilog;
using Shared.Messages;

var builder = WebApplication.CreateBuilder(args);

builder.Host.UseSerilog((context, configuration) =>
    configuration.ReadFrom.Configuration(context.Configuration));

builder.Services.AddMassTransit(x =>
{
    x.UsingRabbitMq((context, cfg) =>
    {
        var rabbitConfig = context.GetRequiredService<IConfiguration>().GetSection("RabbitMq");
        cfg.Host(rabbitConfig["Host"] ?? "localhost", "/", h =>
        {
            h.Username(rabbitConfig["Username"] ?? "guest");
            h.Password(rabbitConfig["Password"] ?? "guest");
        });
    });
});

builder.Services.AddOpenApi(options =>
{
    options.AddDocumentTransformer((document, _, _) =>
    {
        document.Info.Title = "Order API";
        document.Info.Description = "Submit orders for processing via the saga orchestrator";
        document.Info.Version = "v1";
        return Task.CompletedTask;
    });
});

var app = builder.Build();

app.MapOpenApi();
app.MapScalarApiReference();

app.MapPost("/orders", async (IPublishEndpoint publishEndpoint, OrderRequest req) =>
{
    var orderId = Guid.NewGuid();
    await publishEndpoint.Publish(new OrderSubmitted(
        orderId, req.ProductId, req.Quantity, req.Amount, req.Address));

    return Results.Accepted($"/orders/{orderId}", new { OrderId = orderId, Status = "Submitted" });
})
.WithName("SubmitOrder");

app.MapPost("/orders/seed", async (IPublishEndpoint publishEndpoint, int count) =>
{
    if (count <= 0 || count > 100)
    {
        return Results.BadRequest("Count must be between 1 and 100.");
    }

    var products = new[] { "LAPTOP-01", "PHONE-02", "TABLET-03", "MONITOR-04", "KEYBOARD-05", "MOUSE-06", "HEADSET-07" };
    var addresses = new[] { "123 Main St, New York, NY", "456 Oak Ave, Los Angeles, CA", "789 Pine Rd, Chicago, IL", "321 Elm Blvd, Houston, TX", "654 Maple Dr, Phoenix, AZ" };
    var random = new Random();

    var orderIds = new List<Guid>(count);

    for (var i = 0; i < count; i++)
    {
        var orderId = Guid.NewGuid();
        orderIds.Add(orderId);

        await publishEndpoint.Publish(new OrderSubmitted(
            orderId,
            products[random.Next(products.Length)],
            random.Next(1, 10),
            Math.Round((decimal)(random.NextDouble() * 950 + 50), 2),
            addresses[random.Next(addresses.Length)]));
    }

    return Results.Accepted("/orders/seed", new { OrdersSubmitted = orderIds.Count, OrderIds = orderIds });
})
.WithName("SeedOrders");

app.Run();

public record OrderRequest(string ProductId, int Quantity, decimal Amount, string Address);
