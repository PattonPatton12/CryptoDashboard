namespace Ingestion.WebSocket;

/// <summary>Thrown when the remote end closes the socket or an idle timeout forces a close, so the
/// outer resilience loop in <see cref="BinanceWebSocketClient"/> can catch it and reconnect.</summary>
public sealed class WebSocketClosedException(string message) : Exception(message);
