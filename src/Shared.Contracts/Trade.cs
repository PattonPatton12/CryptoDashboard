namespace Shared.Contracts;

public sealed record Trade(
    string Symbol,
    long TradeId,
    decimal Price,
    decimal Quantity,
    DateTimeOffset Timestamp,
    bool IsBuyerMarketMaker);
