using MassTransit;
using OrderSagaWorker;
using Serilog;
using Shared;

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.ClearProviders();
builder.Logging.AddSerilog(new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .CreateLogger(), dispose: true);

builder.Services.AddMassTransit(x =>
{
    x.AddSagaStateMachine<OrderSagaStateMachine, OrderSagaState>(option =>
    {
        option.ConcurrentMessageLimit = 2;
    })
        .MongoDbRepository(r =>
        {
            var mongoConfig = builder.Configuration.GetSection("MongoDb");
            r.Connection = mongoConfig["ConnectionString"] ?? "mongodb://localhost:27017/OrderSagaDb";
            r.DatabaseName = mongoConfig["DatabaseName"] ?? "OrderSagaDb";
        });

    x.UsingRabbitMq((context, cfg) =>
    {
        var rabbitConfig = builder.Configuration.GetSection("RabbitMq");
        cfg.Host(rabbitConfig["Host"] ?? "localhost", "/", h =>
        {
            h.Username(rabbitConfig["Username"] ?? "guest");
            h.Password(rabbitConfig["Password"] ?? "guest");
        });

        cfg.ReceiveEndpoint("order-saga-queue", e =>
        {
            e.ConfigureResilience();
            e.ConfigureSaga<OrderSagaState>(context);
        });
    });

    x.DisableUsageTelemetry();
});

var host = builder.Build();
host.Run();
