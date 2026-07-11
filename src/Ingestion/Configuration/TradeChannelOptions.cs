using System.Threading.Channels;

namespace Ingestion.Configuration;

public sealed class TradeChannelOptions
{
    public int Capacity { get; set; } = 10_000;

    public BoundedChannelFullMode FullMode { get; set; } = BoundedChannelFullMode.DropOldest;
}
