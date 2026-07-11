namespace Ingestion.Configuration;

public sealed class AggregationOptions
{
    public List<TimeSpan> Intervals { get; set; } = [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5)];
}
