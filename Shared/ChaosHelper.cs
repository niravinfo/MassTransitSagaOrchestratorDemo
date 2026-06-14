namespace Shared;

public static class ChaosHelper
{
    private static readonly Random Rng = new();

    public const double InventoryFailureRate = 0.30;
    public const double PaymentFailureRate = 0.50;
    public const double ShipmentFailureRate = 0.30;

    public static bool ShouldFail(double failureRate) => Rng.NextDouble() < failureRate;
}
