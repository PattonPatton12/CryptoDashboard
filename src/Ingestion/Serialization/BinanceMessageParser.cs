using System.Globalization;
using System.Text.Json;
using Shared.Contracts;

namespace Ingestion.Serialization;

/// <summary>
/// Binance's raw stream carries two message shapes on the same socket: subscription acks
/// (<c>{"result":null,"id":1}</c>) and trade events (<c>{"e":"trade",...}</c>). Deserializing as a
/// trade first and checking <see cref="BinanceTradeMessage.EventType"/> is the cheapest way to
/// branch between them.
/// </summary>
public static class BinanceMessageParser
{
    public static Trade? TryParseTrade(ReadOnlySpan<byte> json)
    {
        var message = JsonSerializer.Deserialize(json, BinanceJsonContext.Default.BinanceTradeMessage);

        if (message is not { EventType: "trade" })
        {
            return null;
        }

        if (message.Symbol is null || message.TradeId is null || message.Price is null ||
            message.Quantity is null || message.TradeTime is null)
        {
            return null;
        }

        return new Trade(
            Symbol: message.Symbol,
            TradeId: message.TradeId.Value,
            Price: decimal.Parse(message.Price, CultureInfo.InvariantCulture),
            Quantity: decimal.Parse(message.Quantity, CultureInfo.InvariantCulture),
            Timestamp: DateTimeOffset.FromUnixTimeMilliseconds(message.TradeTime.Value),
            IsBuyerMarketMaker: message.IsBuyerMarketMaker ?? false);
    }

    public static long? TryParseSubscribeAckId(ReadOnlySpan<byte> json)
    {
        var ack = JsonSerializer.Deserialize(json, BinanceJsonContext.Default.BinanceSubscribeAck);
        return ack?.Id;
    }
}
