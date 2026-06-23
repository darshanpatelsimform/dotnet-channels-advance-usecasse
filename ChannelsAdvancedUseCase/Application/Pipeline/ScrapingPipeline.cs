using System.Threading.Channels;
using ChannelsAdvancedUseCase.Application.Configuration;
using ChannelsAdvancedUseCase.Application.Pipeline.Workers;
using ChannelsAdvancedUseCase.Core.Interfaces;
using ChannelsAdvancedUseCase.Core.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ChannelsAdvancedUseCase.Application.Pipeline;

/// <summary>
/// Wires the four pipeline stages together using bounded channels.
///
/// Channel topology:
///
///   UrlProducer
///       │  Channel&lt;UrlItem&gt;  (bounded → back-pressure on producer)
///   DownloaderWorker ×N   (I/O-bound, rate-limited, with retry)
///       │  Channel&lt;HtmlContent&gt; (bounded → back-pressure on downloaders)
///   ParserWorker ×M       (CPU-bound, offloaded to thread-pool)
///       │  Channel&lt;Product&gt;    (bounded → back-pressure on parsers)
///   DatabaseWriter         (batched, time-or-size flushed)
///
/// Completion flows downstream automatically:
///   producer seals urlChannel → downloaders exit → htmlChannel sealed
///   → parsers exit → productChannel sealed → DB writer exits.
/// </summary>
public sealed class ScrapingPipeline(
    IOptions<PipelineConfig> options,
    IHttpClientFactory httpClientFactory,
    IDomainRateLimiter rateLimiter,
    ILoggerFactory loggerFactory) : IScrapingPipeline
{
    private readonly PipelineConfig _config = options.Value;

    public async Task<int> RunAsync(IEnumerable<string> urls, CancellationToken cancellationToken)
    {
        var httpClient = httpClientFactory.CreateClient("scraping");

        // ── Channels ──────────────────────────────────────────────────────────
        // BoundedChannels apply back-pressure: WriteAsync awaits when the
        // channel is full, so a fast stage cannot drown a slow stage.

        var urlChannel = Channel.CreateBounded<UrlItem>(
            new BoundedChannelOptions(_config.UrlChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleWriter = true,
                SingleReader = false
            });

        var htmlChannel = Channel.CreateBounded<HtmlContent>(
            new BoundedChannelOptions(_config.HtmlChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleWriter = false,
                SingleReader = false
            });

        var productChannel = Channel.CreateBounded<Product>(
            new BoundedChannelOptions(_config.ProductChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleWriter = false,
                SingleReader = true
            });

        // ── Stage 1: URL Producer ─────────────────────────────────────────────
        var producer = new UrlProducer(urlChannel.Writer);

        // ── Stage 2: Downloader Workers (I/O-bound) ───────────────────────────
        var allDownloaders = Task.WhenAll(
            Enumerable.Range(0, _config.DownloaderWorkerCount).Select(_ =>
                new DownloaderWorker(
                    urlChannel.Reader, htmlChannel.Writer,
                    httpClient, rateLimiter,
                    loggerFactory.CreateLogger<DownloaderWorker>())
                .RunAsync(cancellationToken)));

        // ── Stage 3: Parser Workers (CPU-bound) ───────────────────────────────
        var allParsers = Task.WhenAll(
            Enumerable.Range(0, _config.ParserWorkerCount).Select(_ =>
                new ParserWorker(
                    htmlChannel.Reader, productChannel.Writer,
                    loggerFactory.CreateLogger<ParserWorker>())
                .RunAsync(cancellationToken)));

        // ── Stage 4: Database Writer ──────────────────────────────────────────
        var dbWriter = new DatabaseWriter(
            productChannel.Reader,
            _config.DatabaseBatchSize,
            _config.DatabaseFlushInterval,
            loggerFactory.CreateLogger<DatabaseWriter>());

        var dbWriterTask = dbWriter.RunAsync(cancellationToken);

        // ── Downstream channel sealing ────────────────────────────────────────
        // ContinueWith fires regardless of success/fault/cancellation, ensuring
        // channels are always sealed so downstream workers are never stuck.
        _ = allDownloaders.ContinueWith(
            _ => htmlChannel.Writer.TryComplete(), TaskScheduler.Default);

        _ = allParsers.ContinueWith(
            _ => productChannel.Writer.TryComplete(), TaskScheduler.Default);

        // ── Run everything concurrently, wait for full completion ─────────────
        await Task.WhenAll(
            producer.ProduceAsync(urls, cancellationToken),
            allDownloaders,
            allParsers,
            dbWriterTask);

        return dbWriter.TotalWritten;
    }
}
