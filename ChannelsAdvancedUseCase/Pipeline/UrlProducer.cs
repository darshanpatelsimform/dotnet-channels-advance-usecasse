using System.Threading.Channels;
using ChannelsAdvancedUseCase.Models;

namespace ChannelsAdvancedUseCase.Pipeline;

/// <summary>
/// Stage 1 — feeds URLs into the pipeline.
/// Marks the channel complete when all URLs are written (success or failure)
/// so downstream stages know there is no more work.
/// </summary>
public sealed class UrlProducer(ChannelWriter<UrlItem> writer)
{
    public async Task ProduceAsync(IEnumerable<string> urls, CancellationToken cancellationToken)
    {
        try
        {
            foreach (var url in urls)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var domain = new Uri(url).Host;
                await writer.WriteAsync(new UrlItem(url, domain), cancellationToken);
            }
        }
        finally
        {
            // Always seal the channel so downloaders exit their ReadAllAsync loops.
            writer.TryComplete();
        }
    }
}
