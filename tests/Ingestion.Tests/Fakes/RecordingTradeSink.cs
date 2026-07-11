using System.Collections.Concurrent;
using Ingestion.Sinks;
using Shared.Contracts;

namespace Ingestion.Tests.Fakes;

public sealed class RecordingTradeSink : ITradeSink
{
    public ConcurrentQueue<Candle> PublishedCandles { get; } = new();

    public ConcurrentQueue<Trade> PublishedSnapshots { get; } = new();

    public Task PublishCandleAsync(Candle candle, CancellationToken ct)
    {
        PublishedCandles.Enqueue(candle);
        return Task.CompletedTask;
    }

    public Task PublishSnapshotAsync(Trade latestTrade, CancellationToken ct)
    {
        PublishedSnapshots.Enqueue(latestTrade);
        return Task.CompletedTask;
    }
}
