namespace ChannelsAdvancedUseCase.Core.Models;

public sealed record HtmlContent(UrlItem Source, string Html, DateTimeOffset DownloadedAt);
