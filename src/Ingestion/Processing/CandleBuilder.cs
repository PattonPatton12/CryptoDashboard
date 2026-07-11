using Shared.Contracts;

namespace Ingestion.Processing;

/// <summary>Mutable accumulator for one (symbol, interval, tumbling window).</summary>
public sealed class CandleBuilder(string symbol, TimeSpan interval, DateTimeOffset windowStart)
{
    private decimal _open;
    private decimal _high;
    private decimal _low;
    private decimal _close;
    private decimal _volume;
    private int _tradeCount;

    public DateTimeOffset WindowStart { get; } = windowStart;

    public DateTimeOffset WindowEnd => WindowStart + interval;

    public int TradeCount => _tradeCount;

    public void Accumulate(Trade trade)
    {
        if (_tradeCount == 0)
        {
            _open = _high = _low = trade.Price;
        }
        else
        {
            if (trade.Price > _high) _high = trade.Price;
            if (trade.Price < _low) _low = trade.Price;
        }

        _close = trade.Price;
        _volume += trade.Quantity;
        _tradeCount++;
    }

    public Candle Build() => new(
        Symbol: symbol,
        Interval: interval,
        WindowStart: WindowStart,
        WindowEnd: WindowEnd,
        Open: _open,
        High: _high,
        Low: _low,
        Close: _close,
        Volume: _volume,
        TradeCount: _tradeCount);
}
