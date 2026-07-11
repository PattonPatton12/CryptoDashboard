namespace Shared.Contracts;

public sealed record Candle(
    string Symbol,
    TimeSpan Interval,
    DateTimeOffset WindowStart,
    DateTimeOffset WindowEnd,
    decimal Open,
    decimal High,
    decimal Low,
    decimal Close,
    decimal Volume,
    int TradeCount);
