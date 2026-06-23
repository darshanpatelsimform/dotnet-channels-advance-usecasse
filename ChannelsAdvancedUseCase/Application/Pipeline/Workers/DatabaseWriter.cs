using System.Threading.Channels;
using ChannelsAdvancedUseCase.Core.Models;
using Microsoft.Extensions.Logging;

namespace ChannelsAdvancedUseCase.Application.Pipeline.Workers;

/// <summary>
/// Stage 4 — collects <see cref="Product"/> records and writes them to the
/// database in batches.  A batch is flushed when it reaches
/// <c>batchSize</c> items OR when <c>flushInterval</c> elapses, whichever
/// comes first — preventing both memory bloat and stale data.
/// </summary>
public sealed class DatabaseWriter(
    ChannelReader<Product> reader,
    int batchSize,
    TimeSpan flushInterval,
    ILogger<DatabaseWriter> logger)
{
    private int _totalWritten;

    // Interlocked ensures safe reads from any monitoring thread.
    public int TotalWritten => _totalWritten;

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var batch = new List<Product>(batchSize);
        var lastFlush = DateTimeOffset.UtcNow;

        try
        {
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
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Drain any items already sitting in the channel before the host kills the process.
            while (reader.TryRead(out var leftover))
                batch.Add(leftover);
        }

        // Final flush uses CancellationToken.None so it completes even after the
        // pipeline token has fired — the 30-second HostOptions.ShutdownTimeout provides the bound.
        if (batch.Count > 0)
            await FlushAsync(batch, CancellationToken.None);
    }

    private async Task FlushAsync(List<Product> batch, CancellationToken cancellationToken)
    {
        // Replace with a real database call (e.g. EF Core BulkInsert / Dapper).
        await Task.Delay(10, cancellationToken);

        var total = Interlocked.Add(ref _totalWritten, batch.Count);
        logger.LogInformation(
            "Flushed {BatchCount,4} products  |  Total: {TotalWritten}",
            batch.Count, total);
    }
}
