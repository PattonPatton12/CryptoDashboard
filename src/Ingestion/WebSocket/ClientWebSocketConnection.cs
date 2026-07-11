using System.Net.WebSockets;

namespace Ingestion.WebSocket;

/// <summary>
/// Real <see cref="IWebSocketConnection"/> implementation wrapping <see cref="ClientWebSocket"/>.
/// A fresh <see cref="ClientWebSocket"/> is required per connection attempt since the BCL type
/// cannot be reconnected once closed or faulted.
/// </summary>
public sealed class ClientWebSocketConnection : IWebSocketConnection
{
    private ClientWebSocket _socket = new();

    public WebSocketState State => _socket.State;

    public async Task ConnectAsync(Uri uri, CancellationToken ct)
    {
        if (_socket.State is not WebSocketState.None)
        {
            _socket.Dispose();
            _socket = new ClientWebSocket();
        }

        await _socket.ConnectAsync(uri, ct).ConfigureAwait(false);
    }

    public Task SendAsync(ReadOnlyMemory<byte> buffer, WebSocketMessageType messageType, bool endOfMessage, CancellationToken ct)
        => _socket.SendAsync(buffer, messageType, endOfMessage, ct).AsTask();

    public Task<ValueWebSocketReceiveResult> ReceiveAsync(Memory<byte> buffer, CancellationToken ct)
        => _socket.ReceiveAsync(buffer, ct).AsTask();

    public Task CloseAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken ct)
        => _socket.CloseAsync(closeStatus, statusDescription, ct);

    public void Abort() => _socket.Abort();

    public ValueTask DisposeAsync()
    {
        _socket.Dispose();
        return ValueTask.CompletedTask;
    }
}
