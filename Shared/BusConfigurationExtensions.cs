namespace Shared;

using MassTransit;
using Shared.Exceptions;

public static class BusConfigurationExtensions
{
    public static void ConfigureResilience(this IReceiveEndpointConfigurator cfg)
    {
        cfg.UseMessageRetry(r =>
        {
            r.Exponential(
                retryLimit: 3,
                minInterval: TimeSpan.FromSeconds(2),
                maxInterval: TimeSpan.FromSeconds(30),
                intervalDelta: TimeSpan.FromSeconds(5)
            );

            r.Handle<NetworkException>();
            r.Handle<TimeoutException>();
            r.Handle<HttpRequestException>();
            r.Handle<InvalidOperationException>(ex => ex.Message.Contains("database locked"));

            r.Ignore<InventoryOutOfStockException>();
            r.Ignore<PaymentDeclinedException>();
        });

        cfg.UseScheduledRedelivery(r => r.Intervals(TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(15)));
    }
}
