using System.Text.Json.Serialization;

namespace Ingestion.Serialization;

/// <summary>
/// Wire shape of a Binance combined-stream trade event
/// (https://binance-docs.github.io/apidocs/spot/en/#trade-streams).
/// Only present on trade messages — absent (null) on subscription ack messages,
/// which is how the two shapes are told apart on the same socket.
/// </summary>
public sealed class BinanceTradeMessage
{
    [JsonPropertyName("e")]
    public string? EventType { get; set; }

    [JsonPropertyName("E")]
    public long? EventTime { get; set; }

    [JsonPropertyName("s")]
    public string? Symbol { get; set; }

    [JsonPropertyName("t")]
    public long? TradeId { get; set; }

    [JsonPropertyName("p")]
    public string? Price { get; set; }

    [JsonPropertyName("q")]
    public string? Quantity { get; set; }

    [JsonPropertyName("T")]
    public long? TradeTime { get; set; }

    [JsonPropertyName("m")]
    public bool? IsBuyerMarketMaker { get; set; }
}
