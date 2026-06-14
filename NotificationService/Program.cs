using MassTransit;
using Serilog;
using Shared;
using Shared.Messages;

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.ClearProviders();
builder.Logging.AddSerilog(new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .CreateLogger(), dispose: true);

builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<SendNotificationConsumer>();

    x.UsingRabbitMq((context, cfg) =>
    {
        var rabbitConfig = context.GetRequiredService<IConfiguration>().GetSection("RabbitMq");
        cfg.Host(rabbitConfig["Host"] ?? "localhost", "/", h =>
        {
            h.Username(rabbitConfig["Username"] ?? "guest");
            h.Password(rabbitConfig["Password"] ?? "guest");
        });

        cfg.ReceiveEndpoint("notification-queue", e =>
        {
            e.ConfigureResilience();
            e.ConfigureConsumer<SendNotificationConsumer>(context);
        });
    });

    x.DisableUsageTelemetry();
});

builder.Build().Run();

public class SendNotificationConsumer : IConsumer<SendNotification>
{
    private readonly ILogger<SendNotificationConsumer> _logger;

    public SendNotificationConsumer(ILogger<SendNotificationConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<SendNotification> context)
    {
        var type = context.Message.IsFailure ? "FAILURE" : "SUCCESS";
        _logger.LogInformation("[Notification] {Type} for Order {OrderId}: {Message}",
            type, context.Message.OrderId, context.Message.Message);

        _logger.LogDebug("[Notification] Simulating email/SMS API call for Order {OrderId}", context.Message.OrderId);
        await DelayHelper.SimulateRandomDelay(5, 15, context.CancellationToken);
    }
}
