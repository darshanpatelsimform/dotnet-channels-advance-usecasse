namespace ChannelsAdvancedUseCase.Core.Interfaces;

public interface IScrapingPipeline
{
    Task<int> RunAsync(IEnumerable<string> urls, CancellationToken cancellationToken);
}
