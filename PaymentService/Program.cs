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
    x.AddConsumer<ProcessPaymentConsumer>();

    x.UsingRabbitMq((context, cfg) =>
    {
        var rabbitConfig = context.GetRequiredService<IConfiguration>().GetSection("RabbitMq");
        cfg.Host(rabbitConfig["Host"] ?? "localhost", "/", h =>
        {
            h.Username(rabbitConfig["Username"] ?? "guest");
            h.Password(rabbitConfig["Password"] ?? "guest");
        });

        cfg.ReceiveEndpoint("payment-queue", e =>
        {
            e.ConfigureConsumer<ProcessPaymentConsumer>(context);
        });
    });

    x.DisableUsageTelemetry();
});

builder.Build().Run();

public class ProcessPaymentConsumer : IConsumer<ProcessPayment>
{
    private readonly ILogger<ProcessPaymentConsumer> _logger;

    public ProcessPaymentConsumer(ILogger<ProcessPaymentConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<ProcessPayment> context)
    {
        _logger.LogInformation("[Payment] Received ProcessPayment for Order {OrderId}, Amount: {Amount:C}",
            context.Message.OrderId, context.Message.Amount);

        try
        {
            _logger.LogDebug("[Payment] Simulating payment gateway API call for Order {OrderId}", context.Message.OrderId);
            await DelayHelper.SimulateRandomDelay(5, 15, context.CancellationToken);

            if (context.Message.Amount > 1000)
            {
                _logger.LogWarning("[Payment] Payment declined for Order {OrderId}: Amount {Amount:C} exceeds limit",
                    context.Message.OrderId, context.Message.Amount);
                throw new PaymentDeclinedException("Payment declined: Amount exceeds limit.");
            }

            if (ChaosHelper.ShouldFail(ChaosHelper.PaymentFailureRate))
            {
                _logger.LogWarning("[Payment] Chaos: randomly failing with PaymentDeclinedException for Order {OrderId}", context.Message.OrderId);
                throw new PaymentDeclinedException($"Chaos: Payment randomly declined for Order {context.Message.OrderId}.");
            }

            _logger.LogInformation("[Payment] Payment processed successfully for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new PaymentProcessed(context.Message.OrderId));
        }
        catch (PaymentDeclinedException ex)
        {
            _logger.LogWarning(ex, "[Payment] Payment declined for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new PaymentFailed(context.Message.OrderId, ex.Message));
        }
        catch (TimeoutException ex)
        {
            _logger.LogWarning(ex, "[Payment] Timeout for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new PaymentFailed(context.Message.OrderId, ex.Message));
        }
        catch (HttpRequestException ex)
        {
            _logger.LogWarning(ex, "[Payment] Gateway error for Order {OrderId}", context.Message.OrderId);
            await context.Publish(new PaymentFailed(context.Message.OrderId, ex.Message));
        }
    }
}
