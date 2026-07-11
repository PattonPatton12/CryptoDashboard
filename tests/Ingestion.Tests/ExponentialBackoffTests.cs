using Ingestion.Configuration;
using Ingestion.WebSocket;

namespace Ingestion.Tests;

public class ExponentialBackoffTests
{
    private static ReconnectOptions Options(bool jitter = false) => new()
    {
        InitialDelay = TimeSpan.FromSeconds(1),
        MaxDelay = TimeSpan.FromSeconds(30),
        BackoffMultiplier = 2.0,
        UseJitter = jitter
    };

    [Fact]
    public void FirstDelay_EqualsInitialDelay()
    {
        var backoff = new ExponentialBackoff(Options());

        Assert.Equal(TimeSpan.FromSeconds(1), backoff.NextDelay());
    }

    [Fact]
    public void SubsequentDelays_GrowExponentially()
    {
        var backoff = new ExponentialBackoff(Options());

        Assert.Equal(TimeSpan.FromSeconds(1), backoff.NextDelay());
        Assert.Equal(TimeSpan.FromSeconds(2), backoff.NextDelay());
        Assert.Equal(TimeSpan.FromSeconds(4), backoff.NextDelay());
        Assert.Equal(TimeSpan.FromSeconds(8), backoff.NextDelay());
    }

    [Fact]
    public void Delay_CapsAtMaxDelay()
    {
        var backoff = new ExponentialBackoff(Options());

        for (var i = 0; i < 10; i++)
        {
            backoff.NextDelay();
        }

        Assert.Equal(TimeSpan.FromSeconds(30), backoff.NextDelay());
    }

    [Fact]
    public void Reset_RestartsFromInitialDelay()
    {
        var backoff = new ExponentialBackoff(Options());
        backoff.NextDelay();
        backoff.NextDelay();

        backoff.Reset();

        Assert.Equal(TimeSpan.FromSeconds(1), backoff.NextDelay());
    }

    [Fact]
    public void Jitter_KeepsDelayWithinExpectedRange()
    {
        var backoff = new ExponentialBackoff(Options(jitter: true));

        var delay = backoff.NextDelay();

        Assert.InRange(delay, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1.2));
    }
}
