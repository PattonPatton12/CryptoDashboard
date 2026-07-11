namespace Ingestion.Configuration;

public sealed class IngestionOptions
{
    public const string SectionName = "Ingestion";

    public ExchangeOptions Exchange { get; set; } = new();

    public ReconnectOptions Reconnect { get; set; } = new();

    public HeartbeatOptions Heartbeat { get; set; } = new();

    public TradeChannelOptions Channel { get; set; } = new();

    public AggregationOptions Aggregation { get; set; } = new();
}
