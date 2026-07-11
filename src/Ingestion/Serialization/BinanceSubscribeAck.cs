using System.Text.Json.Serialization;

namespace Ingestion.Serialization;

public sealed class BinanceSubscribeAck
{
    [JsonPropertyName("result")]
    public object? Result { get; set; }

    [JsonPropertyName("id")]
    public long? Id { get; set; }
}
