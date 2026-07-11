using System.Buffers;
using System.Net.WebSockets;
using System.Text.Json;
using System.Threading.Channels;
using Ingestion.Configuration;
using Ingestion.Serialization;
using Microsoft.Extensions.Options;
using Shared.Contracts;

namespace Ingestion.WebSocket;

public sealed class BinanceWebSocketClient : IExchangeWebSocketClient
{
    private readonly IWebSocketConnection _connection;
    private readonly ChannelWriter<Trade> _tradeWriter;
    private readonly IOptions<IngestionOptions> _options;
    private readonly ILogger<BinanceWebSocketClient> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly ExponentialBackoff _backoff;
    private readonly Dictionary<string, long> _lastTradeIdBySymbol = new(StringComparer.OrdinalIgnoreCase);

    private DateTimeOffset _lastMessageReceivedAt;
    private long _droppedTradeCount;

    public BinanceWebSocketClient(
        IWebSocketConnection connection,
        ChannelWriter<Trade> tradeWriter,
        IOptions<IngestionOptions> options,
        ILogger<BinanceWebSocketClient> logger,
        TimeProvider timeProvider)
    {
        _connection = connection;
        _tradeWriter = tradeWriter;
        _options = options;
        _logger = logger;
        _timeProvider = timeProvider;
        _backoff = new ExponentialBackoff(options.Value.Reconnect);
    }

    public long DroppedTradeCount => Interlocked.Read(ref _droppedTradeCount);

    public async Task RunAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    await ConnectAsync(ct).ConfigureAwait(false);
                    await SubscribeAsync(ct).ConfigureAwait(false);
                    _backoff.Reset();
                    await ReceiveUntilClosedAsync(ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested && ex is WebSocketException or WebSocketClosedException or IOException or ObjectDisposedException or OperationCanceledException)
                {
                    var delay = _backoff.NextDelay();
                    _logger.LogWarning(ex, "Binance WebSocket disconnected, reconnecting in {Delay}", delay);
                    await Task.Delay(delay, ct).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // graceful shutdown
        }
        finally
        {
            await ShutdownAsync().ConfigureAwait(false);
        }
    }

    private async Task ConnectAsync(CancellationToken ct)
    {
        var url = _options.Value.Exchange.WebSocketUrl;
        _logger.LogInformation("Connecting to {Url}", url);
        await _connection.ConnectAsync(new Uri(url), ct).ConfigureAwait(false);
        _logger.LogInformation("Connected to {Url}", url);
    }

    private async Task SubscribeAsync(CancellationToken ct)
    {
        var symbols = _options.Value.Exchange.Symbols;
        var streams = symbols.Select(s => $"{s.ToLowerInvariant()}@trade").ToArray();

        var request = new BinanceSubscribeRequest { Params = streams, Id = 1 };
        var payload = JsonSerializer.SerializeToUtf8Bytes(request, BinanceJsonContext.Default.BinanceSubscribeRequest);

        await _connection.SendAsync(payload, WebSocketMessageType.Text, endOfMessage: true, ct).ConfigureAwait(false);
        _logger.LogInformation("Subscribed to streams: {Streams}", string.Join(", ", streams));
    }

    private async Task ReceiveUntilClosedAsync(CancellationToken ct)
    {
        _lastMessageReceivedAt = _timeProvider.GetUtcNow();
        using var watchdogCts = new CancellationTokenSource();

        var watchdogTask = RunHeartbeatWatchdogAsync(watchdogCts.Token);
        try
        {
            await ReceiveLoopAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            watchdogCts.Cancel();
            await watchdogTask.ConfigureAwait(false);
        }
    }

    private async Task ReceiveLoopAsync(CancellationToken ct)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(8192);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var message = await ReceiveFullMessageAsync(buffer, ct).ConfigureAwait(false);
                _lastMessageReceivedAt = _timeProvider.GetUtcNow();

                if (message is null)
                {
                    throw new WebSocketClosedException("Remote closed the WebSocket connection.");
                }

                ProcessMessage(message.Value.Span);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task<ReadOnlyMemory<byte>?> ReceiveFullMessageAsync(byte[] buffer, CancellationToken ct)
    {
        var writer = new ArrayBufferWriter<byte>();

        while (true)
        {
            var result = await _connection.ReceiveAsync(buffer, ct).ConfigureAwait(false);

            if (result.MessageType == WebSocketMessageType.Close)
            {
                return null;
            }

            writer.Write(buffer.AsSpan(0, result.Count));

            if (result.EndOfMessage)
            {
                return writer.WrittenMemory;
            }
        }
    }

    private void ProcessMessage(ReadOnlySpan<byte> json)
    {
        var trade = BinanceMessageParser.TryParseTrade(json);
        if (trade is not null)
        {
            HandleTrade(trade);
            return;
        }

        var ackId = BinanceMessageParser.TryParseSubscribeAckId(json);
        _logger.LogDebug("Received subscribe ack id={Id}", ackId);
    }

    private void HandleTrade(Trade trade)
    {
        CheckTradeIdOrdering(trade.Symbol, trade.TradeId);

        if (!_tradeWriter.TryWrite(trade))
        {
            Interlocked.Increment(ref _droppedTradeCount);
        }
    }

    private void CheckTradeIdOrdering(string symbol, long tradeId)
    {
        // Binance trade IDs are strictly increasing per symbol. A gap here is expected after a
        // reconnect, since this stream doesn't replay missed trades — logged as a known limitation,
        // not treated as an error. Backfilling via a REST recent-trades call is a possible next step.
        if (_lastTradeIdBySymbol.TryGetValue(symbol, out var lastId) && tradeId - lastId > 1)
        {
            _logger.LogWarning("Trade ID gap detected for {Symbol}: {Last} -> {Current} ({Gap} missing)",
                symbol, lastId, tradeId, tradeId - lastId - 1);
        }

        _lastTradeIdBySymbol[symbol] = tradeId;
    }

    private async Task RunHeartbeatWatchdogAsync(CancellationToken ct)
    {
        var heartbeat = _options.Value.Heartbeat;
        using var timer = new PeriodicTimer(heartbeat.CheckInterval, _timeProvider);

        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                var idleFor = _timeProvider.GetUtcNow() - _lastMessageReceivedAt;
                if (idleFor > heartbeat.IdleTimeout)
                {
                    // ClientWebSocket answers protocol-level pings automatically at the transport layer
                    // and exposes no API to send app-level ping frames, so "heartbeat" here means an
                    // idle-timeout watchdog: force-close a connection that's gone quiet and let the
                    // outer resilience loop reconnect. Abort() (not CloseAsync) is required here since
                    // CloseAsync performs its own internal receive to await the peer's close frame,
                    // which collides with ReceiveLoopAsync's already-outstanding ReceiveAsync and throws
                    // InvalidOperationException; Abort tears the connection down without waiting on anything.
                    _logger.LogWarning("No messages received for {IdleFor}, forcing reconnect", idleFor);
                    _connection.Abort();
                    return;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // normal shutdown when the receive loop ends
        }
    }

    private async Task ShutdownAsync()
    {
        try
        {
            await _connection.CloseAsync(WebSocketCloseStatus.NormalClosure, "shutting down", CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Error closing WebSocket during shutdown");
        }
        finally
        {
            _tradeWriter.TryComplete();
        }
    }
}
