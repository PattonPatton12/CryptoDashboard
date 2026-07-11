using System.Threading.Channels;
using Ingestion.Configuration;
using Ingestion.Processing;
using Ingestion.Tests.Fakes;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Shared.Contracts;

namespace Ingestion.Tests;

public class TradeAggregatorTests
{
    private static readonly DateTimeOffset BaseTime = DateTimeOffset.Parse("2026-01-01T00:00:00Z");

    [Fact]
    public async Task WindowIsFinalized_WhenTradeArrivesInNextWindow()
    {
        var channel = Channel.CreateUnbounded<Trade>();
        var sink = new RecordingTradeSink();
        var timeProvider = new FakeTimeProvider(BaseTime);
        var options = Options.Create(new IngestionOptions
        {
            Aggregation = new AggregationOptions { Intervals = [TimeSpan.FromSeconds(1)] }
        });

        var aggregator = new TradeAggregator(channel.Reader, sink, options, timeProvider, NullLogger<TradeAggregator>.Instance);

        using var cts = new CancellationTokenSource();
        var consumeTask = aggregator.ConsumeAsync(cts.Token);

        await channel.Writer.WriteAsync(new Trade("BTCUSDT", 1, 100m, 1m, BaseTime.AddMilliseconds(100), false));
        await channel.Writer.WriteAsync(new Trade("BTCUSDT", 2, 105m, 2m, BaseTime.AddMilliseconds(500), false));
        await channel.Writer.WriteAsync(new Trade("BTCUSDT", 3, 99m, 3m, BaseTime.AddMilliseconds(900), false));
        // crosses into the next 1s window, finalizing the first
        await channel.Writer.WriteAsync(new Trade("BTCUSDT", 4, 102m, 1m, BaseTime.AddSeconds(1).AddMilliseconds(200), false));

        await WaitUntilAsync(() => sink.PublishedCandles.Count >= 1);

        cts.Cancel();
        await AwaitIgnoringCancellation(consumeTask);

        var candle = Assert.Single(sink.PublishedCandles);
        Assert.Equal("BTCUSDT", candle.Symbol);
        Assert.Equal(TimeSpan.FromSeconds(1), candle.Interval);
        Assert.Equal(BaseTime, candle.WindowStart);
        Assert.Equal(100m, candle.Open);
        Assert.Equal(105m, candle.High);
        Assert.Equal(99m, candle.Low);
        Assert.Equal(99m, candle.Close);
        Assert.Equal(6m, candle.Volume);
        Assert.Equal(3, candle.TradeCount);
    }

    [Fact]
    public async Task SeparateSymbols_AreAggregatedIndependently()
    {
        var channel = Channel.CreateUnbounded<Trade>();
        var sink = new RecordingTradeSink();
        var timeProvider = new FakeTimeProvider(BaseTime);
        var options = Options.Create(new IngestionOptions
        {
            Aggregation = new AggregationOptions { Intervals = [TimeSpan.FromSeconds(1)] }
        });

        var aggregator = new TradeAggregator(channel.Reader, sink, options, timeProvider, NullLogger<TradeAggregator>.Instance);

        using var cts = new CancellationTokenSource();
        var consumeTask = aggregator.ConsumeAsync(cts.Token);

        await channel.Writer.WriteAsync(new Trade("BTCUSDT", 1, 100m, 1m, BaseTime.AddMilliseconds(100), false));
        await channel.Writer.WriteAsync(new Trade("ETHUSDT", 1, 3000m, 1m, BaseTime.AddMilliseconds(150), false));
        await channel.Writer.WriteAsync(new Trade("BTCUSDT", 2, 101m, 1m, BaseTime.AddSeconds(1).AddMilliseconds(50), false));
        await channel.Writer.WriteAsync(new Trade("ETHUSDT", 2, 3010m, 1m, BaseTime.AddSeconds(1).AddMilliseconds(60), false));

        await WaitUntilAsync(() => sink.PublishedCandles.Count >= 2);

        cts.Cancel();
        await AwaitIgnoringCancellation(consumeTask);

        Assert.Equal(2, sink.PublishedCandles.Count);
        Assert.Contains(sink.PublishedCandles, c => c.Symbol == "BTCUSDT" && c.Open == 100m);
        Assert.Contains(sink.PublishedCandles, c => c.Symbol == "ETHUSDT" && c.Open == 3000m);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(5));
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("Condition was not met within the timeout.");
            }

            await Task.Delay(10);
        }
    }

    private static async Task AwaitIgnoringCancellation(Task task)
    {
        try
        {
            await task;
        }
        catch (OperationCanceledException)
        {
        }
    }
}
