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
    x.AddConsumer<CreateShipmentConsumer>();

    x.UsingRabbitMq((context, cfg) =>
    {
        var rabbitConfig = context.GetRequiredService<IConfiguration>().GetSection("RabbitMq");
        cfg.Host(rabbitConfig["Host"] ?? "localhost", "/", h =>
        {
            h.Username(rabbitConfig["Username"] ?? "guest");
            h.Password(rabbitConfig["Password"] ?? "guest");
        });

        cfg.ReceiveEndpoint("shipment-queue", e =>
        {
            e.ConfigureConsumer<CreateShipmentConsumer>(context);
        });
    });

    x.DisableUsageTelemetry();
});

builder.Build().Run();

public class CreateShipmentConsumer : IConsumer<CreateShipment>
{
    private readonly ILogger<CreateShipmentConsumer> _logger;

    public CreateShipmentConsumer(ILogger<CreateShipmentConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<CreateShipment> context)
    {
        _logger.LogInformation("[Shipment] Received CreateShipment for Order {OrderId}, Address: {Address}",
            context.Message.OrderId, context.Message.Address);

        try
        {
            if (ChaosHelper.ShouldFail(ChaosHelper.ShipmentFailureRate))
            {
                _logger.LogWarning("[Shipment] Chaos: random failure for Order {OrderId}", context.Message.OrderId);
                throw new NetworkException($"Chaos: Simulated shipment provider failure for Order {context.Message.OrderId}.");
            }

            _logger.LogDebug("[Shipment] Simulating shipping provider API call for Order {OrderId}", context.Message.OrderId);
            await DelayHelper.SimulateRandomDelay(5, 15, context.CancellationToken);

            _logger.LogInformation("[Shipment] Shipment created for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new ShipmentCreated(context.Message.OrderId));
        }
        catch (NetworkException ex)
        {
            _logger.LogWarning(ex, "[Shipment] Network failure for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new ShipmentFailed(context.Message.OrderId, ex.Message));
        }
        catch (TimeoutException ex)
        {
            _logger.LogWarning(ex, "[Shipment] Timeout for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new ShipmentFailed(context.Message.OrderId, ex.Message));
        }
        catch (HttpRequestException ex)
        {
            _logger.LogWarning(ex, "[Shipment] Carrier API error for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new ShipmentFailed(context.Message.OrderId, ex.Message));
        }
    }
}
