namespace ChannelsAdvancedUseCase.Configuration;

public sealed class PipelineConfig
{
    // Worker counts
    public int DownloaderWorkerCount { get; init; } = 10;
    public int ParserWorkerCount { get; init; } = Environment.ProcessorCount;

    // Bounded channel capacities — create backpressure so fast producers
    // automatically slow down when slow consumers fall behind.
    public int UrlChannelCapacity { get; init; } = 1_000;
    public int HtmlChannelCapacity { get; init; } = 500;
    public int ProductChannelCapacity { get; init; } = 2_000;

    // Rate limiting — prevents overwhelming target websites
    public int MaxRequestsPerDomainPerSecond { get; init; } = 5;

    // Retry policy — exponential back-off on transient failures
    public int MaxRetries { get; init; } = 3;
    public TimeSpan InitialRetryDelay { get; init; } = TimeSpan.FromSeconds(1);

    // Database write batching — reduces round-trips
    public int DatabaseBatchSize { get; init; } = 100;
    public TimeSpan DatabaseFlushInterval { get; init; } = TimeSpan.FromSeconds(5);
}
