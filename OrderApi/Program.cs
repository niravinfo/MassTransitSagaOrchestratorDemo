using MassTransit;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;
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

    x.DisableUsageTelemetry();
});

BsonSerializer.RegisterSerializer(new GuidSerializer(GuidRepresentation.Standard));

builder.Services.AddSingleton(sp =>
{
    var mongoConfig = sp.GetRequiredService<IConfiguration>().GetSection("MongoDb");
    var connectionString = mongoConfig["ConnectionString"] ?? "mongodb://localhost:27017/OrderSagaDb";
    return new MongoClient(connectionString);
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

app.MapPost("/orders", async (IPublishEndpoint publishEndpoint, ILogger<Program> logger, OrderRequest req) =>
{
    var orderId = Guid.NewGuid();
    logger.LogInformation("[API] New order submitted. OrderId: {OrderId}, Product: {ProductId}, Qty: {Qty}, Amount: {Amount:C}",
        orderId, req.ProductId, req.Quantity, req.Amount);

    await publishEndpoint.Publish(new OrderSubmitted(
        orderId, req.ProductId, req.Quantity, req.Amount, req.Address));

    return Results.Accepted($"/orders/{orderId}", new { OrderId = orderId, Status = "Submitted" });
})
.WithName("SubmitOrder");

app.MapPost("/orders/seed", async (IPublishEndpoint publishEndpoint, ILogger<Program> logger, int count) =>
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

    logger.LogInformation("[API] Seeded {Count} orders", count);
    return Results.Accepted("/orders/seed", new { OrdersSubmitted = orderIds.Count, OrderIds = orderIds });
})
.WithName("SeedOrders");

app.MapGet("/orders/{orderId:guid}", async (Guid orderId, MongoClient mongoClient, ILogger<Program> logger) =>
{
    logger.LogInformation("[API] Fetching order status for OrderId: {OrderId}", orderId);

    var database = mongoClient.GetDatabase("OrderSagaDb");
    var collection = database.GetCollection<BsonDocument>("order.saga.states");

    var filter = Builders<BsonDocument>.Filter.Eq("_id", orderId);
    var document = await collection.Find(filter).FirstOrDefaultAsync();

    if (document is null)
    {
        return Results.NotFound(new { OrderId = orderId, Error = "Order not found" });
    }

    var result = new OrderStatusResponse
    {
        OrderId = document["_id"].AsGuid,
        CurrentState = document["CurrentState"].AsString,
        OrderStatus = document.Contains("OrderStatus") ? document["OrderStatus"].AsString : string.Empty,
        FailureReason = document.Contains("FailureReason") && !document["FailureReason"].IsBsonNull ? document["FailureReason"].AsString : null,
        ProductId = document.Contains("ProductId") ? document["ProductId"].AsString : string.Empty,
        Quantity = document.Contains("Quantity") ? document["Quantity"].AsInt32 : 0,
        Amount = document.Contains("Amount") ? document["Amount"].ToDecimal() : 0,
        Address = document.Contains("Address") ? document["Address"].AsString : string.Empty,
        CreatedAt = document.Contains("CreatedAt") ? document["CreatedAt"].ToUniversalTime() : DateTime.MinValue,
        UpdatedAt = document.Contains("UpdatedAt") ? document["UpdatedAt"].ToUniversalTime() : DateTime.MinValue
    };

    return Results.Ok(result);
})
.WithName("GetOrderStatus");

app.Run();

public record OrderRequest(string ProductId, int Quantity, decimal Amount, string Address);

public class OrderStatusResponse
{
    public Guid OrderId { get; set; }
    public string CurrentState { get; set; } = null!;
    public string OrderStatus { get; set; } = null!;
    public string? FailureReason { get; set; }
    public string ProductId { get; set; } = null!;
    public int Quantity { get; set; }
    public decimal Amount { get; set; }
    public string Address { get; set; } = null!;
    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}
