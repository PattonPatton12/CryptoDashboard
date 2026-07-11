using System.Net.WebSockets;

namespace Ingestion.WebSocket;

/// <summary>
/// Thin seam over <see cref="ClientWebSocket"/> so reconnect/backoff logic can be
/// unit-tested against a fake, without touching the network.
/// </summary>
public interface IWebSocketConnection : IAsyncDisposable
{
    WebSocketState State { get; }

    Task ConnectAsync(Uri uri, CancellationToken ct);

    Task SendAsync(ReadOnlyMemory<byte> buffer, WebSocketMessageType messageType, bool endOfMessage, CancellationToken ct);

    Task<ValueWebSocketReceiveResult> ReceiveAsync(Memory<byte> buffer, CancellationToken ct);

    Task CloseAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken ct);

    /// <summary>
    /// Forcefully tears down the connection without performing the graceful close handshake.
    /// Unlike <see cref="CloseAsync"/>, this is safe to call from a task other than the one with a
    /// pending <see cref="ReceiveAsync"/> — CloseAsync performs its own internal receive to await the
    /// peer's close frame, which collides with an already-outstanding receive and throws
    /// InvalidOperationException. Abort has no such collision since it doesn't wait on anything.
    /// </summary>
    void Abort();
}
