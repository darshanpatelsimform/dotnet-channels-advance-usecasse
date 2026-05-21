using System.Threading.Channels;
using ChannelsAdvancedUseCase.Infrastructure;
using ChannelsAdvancedUseCase.Models;

namespace ChannelsAdvancedUseCase.Pipeline;

/// <summary>
/// Stage 2 — I/O-bound workers that download HTML pages.
/// Multiple instances run concurrently and share the same channel reader/writer.
/// Per-domain rate limiting and exponential back-off retry are applied here.
/// </summary>
public sealed class DownloaderWorker(
    ChannelReader<UrlItem> reader,
    ChannelWriter<HtmlContent> writer,
    HttpClient httpClient,
    DomainRateLimiter rateLimiter,
    int maxRetries,
    TimeSpan initialRetryDelay)
{
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        await foreach (var urlItem in reader.ReadAllAsync(cancellationToken))
        {
            try
            {
                // Block until this domain's token-bucket allows another request.
                await rateLimiter.WaitAsync(urlItem.Domain, cancellationToken);

                var html = await RetryPolicy.ExecuteAsync(
                    async () =>
                    {
                        var response = await httpClient.GetAsync(urlItem.Url, cancellationToken);
                        response.EnsureSuccessStatusCode(); // throws on 4xx / 5xx → triggers retry
                        return await response.Content.ReadAsStringAsync(cancellationToken);
                    },
                    maxRetries,
                    initialRetryDelay,
                    cancellationToken,
                    (ex, attempt) => Console.WriteLine(
                        $"[Downloader] Retry {attempt}/{maxRetries} — {urlItem.Url}: {ex.Message}"));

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
                // All retries exhausted: log and move on to the next URL.
                Console.WriteLine($"[Downloader] Permanently failed — {urlItem.Url}: {ex.Message}");
            }
        }
    }
}
