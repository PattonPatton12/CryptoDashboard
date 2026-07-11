using System.Text.Json.Serialization;

namespace Ingestion.Serialization;

public sealed class BinanceSubscribeRequest
{
    [JsonPropertyName("method")]
    public string Method { get; set; } = "SUBSCRIBE";

    [JsonPropertyName("params")]
    public required IReadOnlyList<string> Params { get; set; }

    [JsonPropertyName("id")]
    public required long Id { get; set; }
}
