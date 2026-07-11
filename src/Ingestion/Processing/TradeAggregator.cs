using System.Threading.Channels;
using Ingestion.Configuration;
using Ingestion.Sinks;
using Microsoft.Extensions.Options;
using Shared.Contracts;

namespace Ingestion.Processing;

/// <summary>
/// Builds OHLC candles from the trade stream using tumbling (non-overlapping, fixed-size) windows
/// per (symbol, interval) — not sliding windows. A window is finalized either when a trade for the
/// next window arrives, or by the periodic flush loop during quiet periods.
/// </summary>
public sealed class TradeAggregator
{
    private readonly ChannelReader<Trade> _tradeReader;
    private readonly ITradeSink _sink;
    private readonly IOptions<IngestionOptions> _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<TradeAggregator> _logger;

    private readonly Dictionary<(string Symbol, TimeSpan Interval), CandleBuilder> _activeBuckets = new();
    private readonly object _gate = new();

    public TradeAggregator(
        ChannelReader<Trade> tradeReader,
        ITradeSink sink,
        IOptions<IngestionOptions> options,
        TimeProvider timeProvider,
        ILogger<TradeAggregator> logger)
    {
        _tradeReader = tradeReader;
        _sink = sink;
        _options = options;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    public async Task ConsumeAsync(CancellationToken ct)
    {
        var flushLoops = _options.Value.Aggregation.Intervals
            .Select(interval => RunPeriodicFlushAsync(interval, ct))
            .ToArray();

        var consumeLoop = ConsumeTradesAsync(ct);

        await Task.WhenAll(flushLoops.Append(consumeLoop)).ConfigureAwait(false);
    }

    private async Task ConsumeTradesAsync(CancellationToken ct)
    {
        await foreach (var trade in _tradeReader.ReadAllAsync(ct).ConfigureAwait(false))
        {
            await ProcessTradeAsync(trade, ct).ConfigureAwait(false);
        }
    }

    private async Task ProcessTradeAsync(Trade trade, CancellationToken ct)
    {
        foreach (var interval in _options.Value.Aggregation.Intervals)
        {
            var bucketStart = Floor(trade.Timestamp, interval);
            var key = (trade.Symbol, interval);
            Candle? toPublish = null;

            lock (_gate)
            {
                if (!_activeBuckets.TryGetValue(key, out var builder) || builder.WindowStart != bucketStart)
                {
                    if (builder is { TradeCount: > 0 })
                    {
                        toPublish = builder.Build();
                    }

                    builder = new CandleBuilder(trade.Symbol, interval, bucketStart);
                    _activeBuckets[key] = builder;
                }

                builder.Accumulate(trade);
            }

            if (toPublish is not null)
            {
                await _sink.PublishCandleAsync(toPublish, ct).ConfigureAwait(false);
            }
        }

        await _sink.PublishSnapshotAsync(trade, ct).ConfigureAwait(false);
    }

    private async Task RunPeriodicFlushAsync(TimeSpan interval, CancellationToken ct)
    {
        using var timer = new PeriodicTimer(interval, _timeProvider);

        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                await FlushExpiredAsync(interval, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // normal shutdown
        }
    }

    private async Task FlushExpiredAsync(TimeSpan interval, CancellationToken ct)
    {
        var now = _timeProvider.GetUtcNow();
        List<Candle>? toPublish = null;

        lock (_gate)
        {
            List<(string Symbol, TimeSpan Interval)>? expiredKeys = null;

            foreach (var (key, builder) in _activeBuckets)
            {
                if (key.Interval != interval || now < builder.WindowEnd || builder.TradeCount == 0)
                {
                    continue;
                }

                (toPublish ??= []).Add(builder.Build());
                (expiredKeys ??= []).Add(key);
            }

            if (expiredKeys is not null)
            {
                foreach (var key in expiredKeys)
                {
                    _activeBuckets.Remove(key);
                }
            }
        }

        if (toPublish is null)
        {
            return;
        }

        foreach (var candle in toPublish)
        {
            await _sink.PublishCandleAsync(candle, ct).ConfigureAwait(false);
        }
    }

    private static DateTimeOffset Floor(DateTimeOffset timestamp, TimeSpan interval)
    {
        var ticks = timestamp.UtcTicks - (timestamp.UtcTicks % interval.Ticks);
        return new DateTimeOffset(ticks, TimeSpan.Zero);
    }
}
