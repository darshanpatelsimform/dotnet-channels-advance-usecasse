using Microsoft.Extensions.Options;

namespace ChannelsAdvancedUseCase.Application.Configuration;

internal sealed class PipelineConfigValidator : IValidateOptions<PipelineConfig>
{
    public ValidateOptionsResult Validate(string? name, PipelineConfig options)
    {
        var errors = new List<string>();

        if (options.DownloaderWorkerCount <= 0)
            errors.Add($"{nameof(options.DownloaderWorkerCount)} must be > 0");

        if (options.ParserWorkerCount <= 0)
            errors.Add($"{nameof(options.ParserWorkerCount)} must be > 0");

        if (options.UrlChannelCapacity <= 0)
            errors.Add($"{nameof(options.UrlChannelCapacity)} must be > 0");

        if (options.HtmlChannelCapacity <= 0)
            errors.Add($"{nameof(options.HtmlChannelCapacity)} must be > 0");

        if (options.ProductChannelCapacity <= 0)
            errors.Add($"{nameof(options.ProductChannelCapacity)} must be > 0");

        if (options.MaxRequestsPerDomainPerSecond <= 0)
            errors.Add($"{nameof(options.MaxRequestsPerDomainPerSecond)} must be > 0");

        if (options.MaxRetries < 0)
            errors.Add($"{nameof(options.MaxRetries)} must be >= 0");

        if (options.InitialRetryDelay <= TimeSpan.Zero)
            errors.Add($"{nameof(options.InitialRetryDelay)} must be > 0");

        if (options.DatabaseBatchSize <= 0)
            errors.Add($"{nameof(options.DatabaseBatchSize)} must be > 0");

        if (options.DatabaseFlushInterval <= TimeSpan.Zero)
            errors.Add($"{nameof(options.DatabaseFlushInterval)} must be > 0");

        return errors.Count > 0
            ? ValidateOptionsResult.Fail(errors)
            : ValidateOptionsResult.Success;
    }
}
