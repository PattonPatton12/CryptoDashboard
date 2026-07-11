using System.Text.Json.Serialization;

namespace Ingestion.Serialization;

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.Unspecified)]
[JsonSerializable(typeof(BinanceTradeMessage))]
[JsonSerializable(typeof(BinanceSubscribeRequest))]
[JsonSerializable(typeof(BinanceSubscribeAck))]
internal partial class BinanceJsonContext : JsonSerializerContext
{
}
