namespace ChannelsAdvancedUseCase.Application.Configuration;

public sealed class PipelineConfig
{
    // Worker counts
    public int DownloaderWorkerCount { get; set; } = 4;
    public int ParserWorkerCount { get; set; } = Environment.ProcessorCount;  // not in appsettings — ProcessorCount is the right default

    // Bounded channel capacities — create backpressure so fast producers
    // automatically slow down when slow consumers fall behind.
    public int UrlChannelCapacity { get; set; } = 100;
    public int HtmlChannelCapacity { get; set; } = 50;
    public int ProductChannelCapacity { get; set; } = 200;

    // Rate limiting — prevents overwhelming target websites
    public int MaxRequestsPerDomainPerSecond { get; set; } = 2;

    // Retry policy — exponential back-off on transient failures
    public int MaxRetries { get; set; } = 3;
    public TimeSpan InitialRetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    // Database write batching — reduces round-trips
    public int DatabaseBatchSize { get; set; } = 5;
    public TimeSpan DatabaseFlushInterval { get; set; } = TimeSpan.FromSeconds(3);
}
