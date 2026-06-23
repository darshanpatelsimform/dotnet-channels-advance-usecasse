namespace ChannelsAdvancedUseCase.Core.Interfaces;

public interface IDomainRateLimiter : IAsyncDisposable
{
    Task WaitAsync(string domain, CancellationToken cancellationToken);
}
