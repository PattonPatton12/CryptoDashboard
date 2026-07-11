namespace Ingestion.Configuration;

public sealed class ExchangeOptions
{
    public string Name { get; set; } = "Binance";

    public string WebSocketUrl { get; set; } = "wss://stream.binance.com:9443/ws";

    public List<string> Symbols { get; set; } = [];
}
