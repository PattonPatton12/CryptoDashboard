using System.Threading.Channels;
using Ingestion.Processing;
using Ingestion.WebSocket;
using Shared.Contracts;

namespace Ingestion.Worker;

public sealed class IngestionWorker(
    IExchangeWebSocketClient webSocketClient,
    TradeAggregator aggregator,
    ChannelReader<Trade> tradeReader,
    TimeProvider timeProvider,
    ILogger<IngestionWorker> logger) : BackgroundService
{
    private static readonly TimeSpan GaugeInterval = TimeSpan.FromSeconds(30);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Ingestion host starting");

        var webSocketTask = webSocketClient.RunAsync(stoppingToken);
        var aggregatorTask = aggregator.ConsumeAsync(stoppingToken);
        var gaugeTask = RunBackpressureGaugeAsync(stoppingToken);

        await Task.WhenAll(webSocketTask, aggregatorTask, gaugeTask).ConfigureAwait(false);

        logger.LogInformation("Ingestion host stopped");
    }

    private async Task RunBackpressureGaugeAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(GaugeInterval, timeProvider);

        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                logger.LogInformation(
                    "Backpressure gauge: ChannelDepth={ChannelDepth} DroppedTrades={DroppedTrades}",
                    tradeReader.Count, webSocketClient.DroppedTradeCount);
            }
        }
        catch (OperationCanceledException)
        {
            // normal shutdown
        }
    }
}
