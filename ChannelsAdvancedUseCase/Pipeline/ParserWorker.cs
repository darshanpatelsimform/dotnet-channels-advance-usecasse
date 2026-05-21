using System.Text.RegularExpressions;
using System.Threading.Channels;
using ChannelsAdvancedUseCase.Models;

namespace ChannelsAdvancedUseCase.Pipeline;

/// <summary>
/// Stage 3 — CPU-bound workers that parse HTML into <see cref="Product"/> records.
/// Each item is offloaded to the thread pool via <see cref="Task.Run"/> so that
/// regex processing does not block the async scheduler.
/// </summary>
public sealed class ParserWorker(ChannelReader<HtmlContent> reader, ChannelWriter<Product> writer)
{
    // [£$] matches British-pound sites (books.toscrape.com) as well as dollar-price sites.
    private static readonly Regex PricePattern       = new(@"[£$][\d,]+\.?\d*",            RegexOptions.Compiled);
    private static readonly Regex TitlePattern       = new(@"<title[^>]*>([^<]+)</title>", RegexOptions.Compiled | RegexOptions.IgnoreCase);
    private static readonly Regex AvailabilityPattern = new(@"in[\s-]?stock",              RegexOptions.Compiled | RegexOptions.IgnoreCase);

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        await foreach (var content in reader.ReadAllAsync(cancellationToken))
        {
            try
            {
                // Task.Run moves CPU-bound work off the async scheduler thread
                // so other async operations remain responsive.
                var product = await Task.Run(() => Parse(content), cancellationToken);
                await writer.WriteAsync(product, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Parser] Failed — {content.Source.Url}: {ex.Message}");
            }
        }
    }

    private static Product Parse(HtmlContent content)
    {
        var html = content.Html;

        var titleMatch = TitlePattern.Match(html);
        var name = titleMatch.Success ? titleMatch.Groups[1].Value.Trim() : "Unknown";

        var priceMatch = PricePattern.Match(html);
        var price = priceMatch.Success
            ? decimal.Parse(priceMatch.Value[1..].Replace(",", ""))  // [1..] skips the currency symbol (£ or $)
            : 0m;

        var isAvailable = AvailabilityPattern.IsMatch(html);

        return new Product(content.Source.Url, name, price, isAvailable, DateTimeOffset.UtcNow);
    }
}
