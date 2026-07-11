using System.Threading.Channels;
using Ingestion.Configuration;
using Shared.Contracts;

namespace Ingestion.Processing;

public static class TradeChannelFactory
{
    public static Channel<Trade> Create(TradeChannelOptions options) =>
        Channel.CreateBounded<Trade>(new BoundedChannelOptions(options.Capacity)
        {
            FullMode = options.FullMode,
            SingleReader = true,
            SingleWriter = true,
            AllowSynchronousContinuations = false
        });
}
