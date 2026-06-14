namespace Shared;

public static class DelayHelper
{
    private static readonly Random SharedRandom = new();

    public static async Task SimulateDelay(TimeSpan delay, CancellationToken cancellationToken = default)
    {
        var elapsed = TimeSpan.Zero;
        var step = TimeSpan.FromMilliseconds(300);

        while (elapsed < delay)
        {
            var remaining = delay - elapsed;
            var waitTime = remaining < step ? remaining : step;
            await Task.Delay(waitTime, cancellationToken);
            elapsed += waitTime;
        }
    }

    public static Task SimulateDelay(int milliseconds, CancellationToken cancellationToken = default)
        => SimulateDelay(TimeSpan.FromMilliseconds(milliseconds), cancellationToken);

    public static Task SimulateRandomDelay(int minSeconds, int maxSeconds, CancellationToken cancellationToken = default)
    {
        var delayMs = SharedRandom.Next(minSeconds * 1000, maxSeconds * 1000 + 1);
        return SimulateDelay(delayMs, cancellationToken);
    }
}
