using ChannelsAdvancedUseCase.Configuration;
using ChannelsAdvancedUseCase.Pipeline;

// ── Pipeline configuration ─────────────────────────────────────────────────────
var config = new PipelineConfig
{
    DownloaderWorkerCount         = 4,
    ParserWorkerCount             = Environment.ProcessorCount,
    UrlChannelCapacity            = 100,
    HtmlChannelCapacity           = 50,
    ProductChannelCapacity        = 200,
    MaxRequestsPerDomainPerSecond = 2,    // polite: 2 req/s per domain on real servers
    MaxRetries                    = 3,
    InitialRetryDelay             = TimeSpan.FromSeconds(1),
    DatabaseBatchSize             = 5,
    DatabaseFlushInterval         = TimeSpan.FromSeconds(3)
};

// ── Graceful shutdown on Ctrl+C ────────────────────────────────────────────────
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    Console.WriteLine("\n[Main] Cancellation requested — draining pipeline...");
    cts.Cancel();
};

// ── Real public URLs (scraping-practice sandboxes — no robots.txt restrictions) ─
//
//  books.toscrape.com  — 50 paginated catalogue pages; each lists 20 books
//                        with a £-price and In/Out-of-stock availability.
//
//  quotes.toscrape.com — 10 paginated pages; exercises the per-domain rate
//                        limiter independently of books.toscrape.com.
//
static IEnumerable<string> Urls() =>
[
    ..Enumerable.Range(1, 20).Select(n => $"https://books.toscrape.com/catalogue/page-{n}.html"),
    ..Enumerable.Range(1, 10).Select(n => $"https://quotes.toscrape.com/page/{n}/"),
];

// ── Run ────────────────────────────────────────────────────────────────────────
var urls = Urls().ToList();

Console.WriteLine($"""
[Main] Distributed web-scraping pipeline
       URLs        : {urls.Count}
       Domains     : books.toscrape.com, quotes.toscrape.com
       Downloaders : {config.DownloaderWorkerCount}
       Parsers     : {config.ParserWorkerCount}
       Rate limit  : {config.MaxRequestsPerDomainPerSecond} req/s per domain
       Max retries : {config.MaxRetries}
""");

var sw = System.Diagnostics.Stopwatch.StartNew();
try
{
    // PoliteHandler injects a User-Agent on every request.
    // Uses live HTTP — no mock handler.
    using var pipeline = new ScrapingPipeline(config, new PoliteHandler());

    var total = await pipeline.RunAsync(urls, cts.Token);
    sw.Stop();

    Console.WriteLine($"\n[Main] ✓ Done — {total} products stored in {sw.Elapsed.TotalSeconds:F2}s");
}
catch (OperationCanceledException)
{
    Console.WriteLine("[Main] Pipeline cancelled.");
}

// ── Polite HTTP handler ───────────────────────────────────────────────────────
// Wraps the default handler to inject a descriptive User-Agent so that server
// logs can identify the bot and operators can contact the owner if needed.
sealed class PoliteHandler() : DelegatingHandler(new HttpClientHandler())
{
    protected override Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request, CancellationToken cancellationToken)
    {
        request.Headers.TryAddWithoutValidation(
            "User-Agent", "Mozilla/5.0 (compatible; ScrapingPipelineDemo/1.0)");
        return base.SendAsync(request, cancellationToken);
    }
}
