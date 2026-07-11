namespace Ingestion.WebSocket;

public interface IExchangeWebSocketClient
{
    /// <summary>
    /// Connects, subscribes, and streams trades into the configured channel until <paramref name="ct"/>
    /// is cancelled. Internally reconnects with backoff on disconnect — only returns on cancellation.
    /// </summary>
    Task RunAsync(CancellationToken ct);

    /// <summary>Trades dropped because the downstream channel was full (see ChannelOptions.FullMode).</summary>
    long DroppedTradeCount { get; }
}
