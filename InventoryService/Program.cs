using MassTransit;
using Serilog;
using Shared;
using Shared.Exceptions;
using Shared.Messages;

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.ClearProviders();
builder.Logging.AddSerilog(new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .CreateLogger(), dispose: true);

builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<ReserveInventoryConsumer>();
    x.AddConsumer<ReleaseInventoryConsumer>();

    x.UsingRabbitMq((context, cfg) =>
    {
        var rabbitConfig = context.GetRequiredService<IConfiguration>().GetSection("RabbitMq");
        cfg.Host(rabbitConfig["Host"] ?? "localhost", "/", h =>
        {
            h.Username(rabbitConfig["Username"] ?? "guest");
            h.Password(rabbitConfig["Password"] ?? "guest");
        });

        cfg.ReceiveEndpoint("inventory-queue", e =>
        {
            e.ConfigureConsumer<ReserveInventoryConsumer>(context);
            e.ConfigureConsumer<ReleaseInventoryConsumer>(context);
        });
    });

    x.DisableUsageTelemetry();
});

builder.Build().Run();

public class ReserveInventoryConsumer : IConsumer<ReserveInventory>
{
    private readonly ILogger<ReserveInventoryConsumer> _logger;

    public ReserveInventoryConsumer(ILogger<ReserveInventoryConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<ReserveInventory> context)
    {
        _logger.LogInformation("[Inventory] Received ReserveInventory for Order {OrderId}, Product: {ProductId}, Qty: {Quantity}",
            context.Message.OrderId, context.Message.ProductId, context.Message.Quantity);

        try
        {
            if (context.Message.ProductId == "OUTOFSTOCK")
            {
                _logger.LogWarning("[Inventory] Product {ProductId} is out of stock", context.Message.ProductId);
                throw new InventoryOutOfStockException($"Product {context.Message.ProductId} is out of stock.");
            }

            if (context.Message.ProductId == "FLAKY")
            {
                _logger.LogWarning("[Inventory] Simulated network timeout for Product {ProductId}", context.Message.ProductId);
                throw new NetworkException("Simulated network timeout");
            }

            if (ChaosHelper.ShouldFail(ChaosHelper.InventoryFailureRate))
            {
                if (ChaosHelper.ShouldFail(0.5))
                {
                    _logger.LogWarning("[Inventory] Chaos: randomly failing with InventoryOutOfStockException for Order {OrderId}", context.Message.OrderId);
                    throw new InventoryOutOfStockException($"Chaos: Product {context.Message.ProductId} randomly out of stock.");
                }
                else
                {
                    _logger.LogWarning("[Inventory] Chaos: randomly failing with NetworkException for Order {OrderId}", context.Message.OrderId);
                    throw new NetworkException($"Chaos: Simulated network timeout for Order {context.Message.OrderId}");
                }
            }

            _logger.LogDebug("[Inventory] Simulating DB call to reserve inventory for Order {OrderId}", context.Message.OrderId);
            await DelayHelper.SimulateRandomDelay(5, 15, context.CancellationToken);

            _logger.LogInformation("[Inventory] Inventory reserved successfully for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new InventoryReserved(context.Message.OrderId));
        }
        catch (InventoryOutOfStockException ex)
        {
            _logger.LogWarning(ex, "[Inventory] Out of stock for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new InventoryOutOfStock(context.Message.OrderId, ex.Message));
        }
        catch (NetworkException ex)
        {
            _logger.LogWarning(ex, "[Inventory] Network failure for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new InventoryOutOfStock(context.Message.OrderId, ex.Message));
        }
        catch (TimeoutException ex)
        {
            _logger.LogWarning(ex, "[Inventory] Timeout for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new InventoryOutOfStock(context.Message.OrderId, ex.Message));
        }
    }
}

public class ReleaseInventoryConsumer : IConsumer<ReleaseInventory>
{
    private readonly ILogger<ReleaseInventoryConsumer> _logger;

    public ReleaseInventoryConsumer(ILogger<ReleaseInventoryConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<ReleaseInventory> context)
    {
        _logger.LogInformation("[Inventory] Releasing {Quantity} of {ProductId} for Order {OrderId}",
            context.Message.Quantity, context.Message.ProductId, context.Message.OrderId);

        _logger.LogDebug("[Inventory] Simulating DB call to release inventory for Order {OrderId}", context.Message.OrderId);
        await DelayHelper.SimulateRandomDelay(5, 15, context.CancellationToken);
    }
}
