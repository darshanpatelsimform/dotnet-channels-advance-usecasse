namespace ChannelsAdvancedUseCase.Core.Models;

public sealed record UrlItem(string Url, string Domain, int RetryCount = 0)
{
    public bool CanRetry(int maxRetries) => RetryCount < maxRetries;
    public UrlItem WithRetry() => this with { RetryCount = RetryCount + 1 };
}
