using System.Threading.Channels;
using ChannelsAdvancedUseCase.Core.Interfaces;
using ChannelsAdvancedUseCase.Core.Models;
using Microsoft.Extensions.Logging;

namespace ChannelsAdvancedUseCase.Application.Pipeline.Workers;

/// <summary>
/// Stage 2 — I/O-bound workers that download HTML pages.
/// Multiple instances run concurrently and share the same channel reader/writer.
/// Retry logic is handled transparently by the Polly resilience pipeline
/// configured on the named "scraping" HttpClient in ServiceCollectionExtensions.
/// </summary>
public sealed class DownloaderWorker(
    ChannelReader<UrlItem> reader,
    ChannelWriter<HtmlContent> writer,
    HttpClient httpClient,
    IDomainRateLimiter rateLimiter,
    ILogger<DownloaderWorker> logger)
{
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        await foreach (var urlItem in reader.ReadAllAsync(cancellationToken))
        {
            try
            {
                // Block until this domain's token-bucket allows another request.
                await rateLimiter.WaitAsync(urlItem.Domain, cancellationToken);

                // Polly's retry pipeline (exponential back-off) is attached to the
                // HttpClient — retries happen automatically on transient failures
                // without any manual wrapping here.
                using var response = await httpClient.GetAsync(urlItem.Url, cancellationToken);
                response.EnsureSuccessStatusCode();
                var html = await response.Content.ReadAsStringAsync(cancellationToken);

                await writer.WriteAsync(
                    new HtmlContent(urlItem, html, DateTimeOffset.UtcNow),
                    cancellationToken);
            }
            catch (OperationCanceledException)
            {
                throw; // propagate cancellation; do not swallow
            }
            catch (Exception ex)
            {
                // All Polly retries exhausted: log and move on to the next URL.
                logger.LogError(ex, "Permanently failed — {Url}", urlItem.Url);
            }
        }
    }
}
