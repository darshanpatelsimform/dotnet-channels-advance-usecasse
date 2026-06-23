using System.Diagnostics;
using ChannelsAdvancedUseCase.Core.Interfaces;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace ChannelsAdvancedUseCase.Host.Services;

/// <summary>
/// Runs the scraping pipeline as a hosted background service.
///
/// Inherits <see cref="BackgroundService"/> so:
///   • <c>stoppingToken</c> in <see cref="ExecuteAsync"/> fires on Ctrl+C or host shutdown —
///     the pipeline cancels and drains correctly.
///   • <c>StopAsync</c> (provided by the base class) cancels <c>stoppingToken</c> and
///     awaits <c>ExecuteAsync</c> up to <c>HostOptions.ShutdownTimeout</c>.
/// </summary>
public sealed class ScrapingService(
    IScrapingPipeline pipeline,
    ILogger<ScrapingService> logger,
    IHostApplicationLifetime lifetime) : BackgroundService
{
    private static IEnumerable<string> GetUrls() =>
    [
        ..Enumerable.Range(1, 20).Select(n => $"https://books.toscrape.com/catalogue/page-{n}.html"),
        ..Enumerable.Range(1, 10).Select(n => $"https://quotes.toscrape.com/page/{n}/"),
    ];

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var urls = GetUrls().ToList();

        logger.LogInformation(
            "Starting scraping pipeline | URLs: {UrlCount} | Domains: books.toscrape.com, quotes.toscrape.com",
            urls.Count);

        var sw = Stopwatch.StartNew();
        try
        {
            var total = await pipeline.RunAsync(urls, stoppingToken);
            sw.Stop();
            logger.LogInformation(
                "Pipeline complete — {Total} products stored in {Elapsed:F2}s",
                total, sw.Elapsed.TotalSeconds);
        }
        catch (OperationCanceledException ex)
        {
            logger.LogWarning(ex, "Pipeline cancelled after {Elapsed:F2}s", sw.Elapsed.TotalSeconds);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Pipeline failed after {Elapsed:F2}s", sw.Elapsed.TotalSeconds);
        }
        finally
        {
            // Signal the host to shut down once the pipeline finishes (success or failure).
            lifetime.StopApplication();
        }
    }
}
