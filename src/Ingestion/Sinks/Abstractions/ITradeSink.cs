using Shared.Contracts;

namespace Ingestion.Sinks;

/// <summary>
/// Forward-compat seam: Component 2 (Redis contract) adds a RedisTradeSink implementing this
/// interface and swaps it in via DI, with zero changes to TradeAggregator.
/// </summary>
public interface ITradeSink
{
    Task PublishCandleAsync(Candle candle, CancellationToken ct);

    /// <summary>Maps to the future Redis `SET snapshot:{symbol}` key.</summary>
    Task PublishSnapshotAsync(Trade latestTrade, CancellationToken ct);
}
