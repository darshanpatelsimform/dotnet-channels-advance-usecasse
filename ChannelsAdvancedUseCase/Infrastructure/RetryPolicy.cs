namespace ChannelsAdvancedUseCase.Infrastructure;

public static class RetryPolicy
{
    /// <summary>
    /// Executes <paramref name="operation"/> up to <c>1 + maxRetries</c> times,
    /// doubling the delay between each attempt (exponential back-off).
    /// </summary>
    public static async Task<T> ExecuteAsync<T>(
        Func<Task<T>> operation,
        int maxRetries,
        TimeSpan initialDelay,
        CancellationToken cancellationToken,
        Action<Exception, int>? onRetry = null)
    {
        var delay = initialDelay;

        for (var attempt = 0; ; attempt++)
        {
            try
            {
                return await operation();
            }
            catch (Exception ex) when (attempt < maxRetries && !cancellationToken.IsCancellationRequested)
            {
                onRetry?.Invoke(ex, attempt + 1);
                await Task.Delay(delay, cancellationToken);
                delay = TimeSpan.FromTicks(delay.Ticks * 2); // double delay each retry
            }
        }
    }
}
