using System.Threading.Channels;
using ChannelsAdvancedUseCase.Models;

namespace ChannelsAdvancedUseCase.Pipeline;

/// <summary>
/// Stage 4 — collects <see cref="Product"/> records and writes them to the
/// database in batches.  A batch is flushed when it reaches
/// <c>batchSize</c> items OR when <c>flushInterval</c> elapses, whichever
/// comes first — preventing both memory bloat and stale data.
/// </summary>
public sealed class DatabaseWriter(
    ChannelReader<Product> reader,
    int batchSize,
    TimeSpan flushInterval)
{
    public int TotalWritten { get; private set; }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var batch = new List<Product>(batchSize);
        var lastFlush = DateTimeOffset.UtcNow;

        await foreach (var product in reader.ReadAllAsync(cancellationToken))
        {
            batch.Add(product);

            var shouldFlush = batch.Count >= batchSize
                || (DateTimeOffset.UtcNow - lastFlush) >= flushInterval;

            if (shouldFlush)
            {
                await FlushAsync(batch, cancellationToken);
                lastFlush = DateTimeOffset.UtcNow;
                batch.Clear();
            }
        }

        // Flush whatever is left after the channel is drained and closed.
        if (batch.Count > 0)
            await FlushAsync(batch, cancellationToken);
    }

    private async Task FlushAsync(List<Product> batch, CancellationToken cancellationToken)
    {
        // Replace with a real database call (e.g. EF Core BulkInsert / Dapper).
        await Task.Delay(10, cancellationToken);

        TotalWritten += batch.Count;
        Console.WriteLine($"[DB Writer] Flushed {batch.Count,4} products  |  Total: {TotalWritten}");
    }
}
