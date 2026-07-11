namespace Ingestion.Configuration;

public sealed class HeartbeatOptions
{
    public TimeSpan IdleTimeout { get; set; } = TimeSpan.FromMinutes(1);

    public TimeSpan CheckInterval { get; set; } = TimeSpan.FromSeconds(5);
}
