namespace ChannelsAdvancedUseCase.Core.Models;

public sealed record Product(
    string Url,
    string Name,
    decimal Price,
    bool IsAvailable,
    DateTimeOffset ParsedAt);
