using System.Threading.Channels;
using Ingestion.Configuration;
using Ingestion.Processing;
using Ingestion.Sinks;
using Ingestion.WebSocket;
using Ingestion.Worker;
using Microsoft.Extensions.Options;
using Serilog;
using Shared.Contracts;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddOptions<IngestionOptions>()
    .Bind(builder.Configuration.GetSection(IngestionOptions.SectionName))
    .ValidateOnStart();
builder.Services.AddSingleton<IValidateOptions<IngestionOptions>, IngestionOptionsValidator>();

builder.Services.AddSingleton(TimeProvider.System);

builder.Services.AddSingleton(sp =>
    TradeChannelFactory.Create(sp.GetRequiredService<IOptions<IngestionOptions>>().Value.Channel));
builder.Services.AddSingleton(sp => sp.GetRequiredService<Channel<Trade>>().Reader);
builder.Services.AddSingleton(sp => sp.GetRequiredService<Channel<Trade>>().Writer);

builder.Services.AddSingleton<IWebSocketConnection, ClientWebSocketConnection>();
builder.Services.AddSingleton<IExchangeWebSocketClient, BinanceWebSocketClient>();
builder.Services.AddSingleton<ITradeSink, ConsoleTradeSink>();
builder.Services.AddSingleton<TradeAggregator>();
builder.Services.AddHostedService<IngestionWorker>();

builder.Logging.ClearProviders();
builder.Services.AddSerilog((services, loggerConfig) => loggerConfig
    .ReadFrom.Configuration(builder.Configuration)
    .ReadFrom.Services(services)
    .Enrich.FromLogContext()
    .Enrich.WithMachineName()
    .Enrich.WithThreadId()
    .WriteTo.Console());

var host = builder.Build();
await host.RunAsync();
