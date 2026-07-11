using Shared.Contracts;

namespace Ingestion.Sinks;

public sealed class ConsoleTradeSink(ILogger<ConsoleTradeSink> logger) : ITradeSink
{
    public Task PublishCandleAsync(Candle candle, CancellationToken ct)
    {
        using (logger.BeginScope(new Dictionary<string, object> { ["Symbol"] = candle.Symbol }))
        {
            logger.LogInformation(
                "Candle closed {Symbol} {Interval} O={Open} H={High} L={Low} C={Close} Volume={Volume} Trades={TradeCount}",
                candle.Symbol, candle.Interval, candle.Open, candle.High, candle.Low, candle.Close, candle.Volume, candle.TradeCount);
        }

        return Task.CompletedTask;
    }

    public Task PublishSnapshotAsync(Trade latestTrade, CancellationToken ct)
    {
        var latency = DateTimeOffset.UtcNow - latestTrade.Timestamp;
        logger.LogDebug(
            "Snapshot {Symbol} Price={Price} Latency={Latency}",
            latestTrade.Symbol, latestTrade.Price, latency);

        return Task.CompletedTask;
    }
}
