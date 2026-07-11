using System.Text;
using Ingestion.Serialization;

namespace Ingestion.Tests;

public class BinanceTradeMessageParsingTests
{
    private const string TradeJson = """
        {"e":"trade","E":1730000000123,"s":"BTCUSDT","t":123456789,"p":"64123.45000000","q":"0.00123000","b":100,"a":200,"T":1730000000100,"m":true,"M":true}
        """;

    private const string SubscribeAckJson = """{"result":null,"id":1}""";

    [Fact]
    public void TryParseTrade_OnTradeMessage_ReturnsMappedTrade()
    {
        var trade = BinanceMessageParser.TryParseTrade(Encoding.UTF8.GetBytes(TradeJson));

        Assert.NotNull(trade);
        Assert.Equal("BTCUSDT", trade!.Symbol);
        Assert.Equal(123456789L, trade.TradeId);
        Assert.Equal(64123.45000000m, trade.Price);
        Assert.Equal(0.00123000m, trade.Quantity);
        Assert.Equal(DateTimeOffset.FromUnixTimeMilliseconds(1730000000100), trade.Timestamp);
        Assert.True(trade.IsBuyerMarketMaker);
    }

    [Fact]
    public void TryParseTrade_OnSubscribeAck_ReturnsNull()
    {
        var trade = BinanceMessageParser.TryParseTrade(Encoding.UTF8.GetBytes(SubscribeAckJson));

        Assert.Null(trade);
    }

    [Fact]
    public void TryParseSubscribeAckId_OnAckMessage_ReturnsId()
    {
        var id = BinanceMessageParser.TryParseSubscribeAckId(Encoding.UTF8.GetBytes(SubscribeAckJson));

        Assert.Equal(1L, id);
    }

    [Fact]
    public void TryParseSubscribeAckId_OnTradeMessage_ReturnsNull()
    {
        var id = BinanceMessageParser.TryParseSubscribeAckId(Encoding.UTF8.GetBytes(TradeJson));

        Assert.Null(id);
    }
}
