using Ingestion.Configuration;

namespace Ingestion.WebSocket;

/// <summary>
/// Hand-rolled rather than Polly, so the algorithm stays visible and explainable.
/// Polly.Retry / Polly.Contrib.WaitAndRetry is the production-grade drop-in replacement
/// if this needs richer jitter strategies or circuit-breaking later.
/// </summary>
public sealed class ExponentialBackoff(ReconnectOptions options)
{
    private readonly Random _random = new();
    private int _attempt;

    public TimeSpan NextDelay()
    {
        var exponential = options.InitialDelay * Math.Pow(options.BackoffMultiplier, _attempt);
        _attempt++;

        var capped = exponential > options.MaxDelay ? options.MaxDelay : exponential;

        if (!options.UseJitter)
        {
            return capped;
        }

        var jitterMs = _random.NextDouble() * capped.TotalMilliseconds * 0.2;
        return capped + TimeSpan.FromMilliseconds(jitterMs);
    }

    public void Reset() => _attempt = 0;
}
