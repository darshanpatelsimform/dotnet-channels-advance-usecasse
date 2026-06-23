using System.Collections.Concurrent;
using ChannelsAdvancedUseCase.Core.Interfaces;

namespace ChannelsAdvancedUseCase.Infrastructure.RateLimiting;

/// <summary>
/// Per-domain token-bucket rate limiter built on <see cref="SemaphoreSlim"/> and
/// <see cref="Timer"/>.  Each domain gets its own bucket that starts full and is
/// replenished back to <c>maxRequestsPerSecond</c> every second.
/// Workers that call <see cref="WaitAsync"/> block until a token is available,
/// providing natural back-pressure without dropping requests.
/// </summary>
public sealed class DomainRateLimiter : IDomainRateLimiter, IDisposable
{
    private readonly int _maxRequestsPerSecond;

    // Lazy<T> + ConcurrentDictionary ensures each domain creates exactly one limiter
    // even when multiple downloader threads race on the first request.
    private readonly ConcurrentDictionary<string, Lazy<DomainBucket>> _buckets = new();

    private volatile bool _disposed;

    public DomainRateLimiter(int maxRequestsPerSecond)
    {
        _maxRequestsPerSecond = maxRequestsPerSecond;
    }

    public Task WaitAsync(string domain, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var bucket = _buckets
            .GetOrAdd(domain, _ => new Lazy<DomainBucket>(() => new DomainBucket(_maxRequestsPerSecond)))
            .Value;

        return bucket.WaitAsync(cancellationToken);
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        foreach (var lazy in _buckets.Values)
            if (lazy.IsValueCreated)
                lazy.Value.Dispose();

        _buckets.Clear();
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    // ── Inner token bucket ────────────────────────────────────────────────────
    private sealed class DomainBucket : IDisposable
    {
        private readonly int _max;
        private readonly SemaphoreSlim _semaphore;
        private readonly Timer _replenishTimer;

        public DomainBucket(int max)
        {
            _max = max;
            _semaphore = new SemaphoreSlim(max, max);
            // Replenish once per second — runs on the thread-pool, never blocks.
            _replenishTimer = new Timer(_ => Replenish(), null,
                TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1));
        }

        public Task WaitAsync(CancellationToken cancellationToken)
            => _semaphore.WaitAsync(cancellationToken);

        private void Replenish()
        {
            var deficit = _max - _semaphore.CurrentCount;
            if (deficit > 0)
                _semaphore.Release(deficit);
        }

        public void Dispose()
        {
            _replenishTimer.Dispose();
            _semaphore.Dispose();
        }
    }
}
