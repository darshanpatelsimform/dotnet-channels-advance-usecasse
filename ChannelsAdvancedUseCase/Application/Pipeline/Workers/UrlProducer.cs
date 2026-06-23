using System.Threading.Channels;
using ChannelsAdvancedUseCase.Core.Models;

namespace ChannelsAdvancedUseCase.Application.Pipeline.Workers;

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
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Seal the channel with the error so downstream ReadAllAsync throws
            // instead of draining normally and reporting a false success.
            writer.TryComplete(ex);
            throw;
        }
        finally
        {
            // Always seal the channel so downloaders exit their ReadAllAsync loops.
            // TryComplete is a no-op if already called in the catch block above.
            writer.TryComplete();
        }
    }
}
