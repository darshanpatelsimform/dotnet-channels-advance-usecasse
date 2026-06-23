namespace ChannelsAdvancedUseCase.Infrastructure.Http;

/// <summary>
/// Injects a descriptive User-Agent on every outgoing request so that server
/// logs can identify the bot and operators can contact the owner if needed.
/// </summary>
public sealed class PoliteHandler() : DelegatingHandler
{
    protected override Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request, CancellationToken cancellationToken)
    {
        request.Headers.TryAddWithoutValidation(
            "User-Agent", "Mozilla/5.0 (compatible; ScrapingPipelineDemo/1.0)");
        return base.SendAsync(request, cancellationToken);
    }
}
