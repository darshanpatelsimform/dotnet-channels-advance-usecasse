# Distributed Web Scraping Pipeline

A production-pattern web scraper built with **`System.Threading.Channels`** in .NET 10.
The system processes URLs through four isolated stages connected by bounded channels,
demonstrating back-pressure, per-domain rate limiting, exponential back-off retry, and
batched database writes — all without a third-party framework.

The project follows **industry-standard layering**: dependency injection via
`Microsoft.Extensions.Hosting`, structured logging via `ILogger<T>`, the options pattern
for configuration, and an interface-driven abstraction layer for testability.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Dependency Injection & Hosting](#dependency-injection--hosting)
4. [Pipeline Stages](#pipeline-stages)
   - [Stage 1 - URL Producer](#stage-1--url-producer)
   - [Stage 2 - Downloader Workers](#stage-2--downloader-workers-io-bound)
   - [Stage 3 - Parser Workers](#stage-3--parser-workers-cpu-bound)
   - [Stage 4 - Database Writer](#stage-4--database-writer)
5. [Infrastructure](#infrastructure)
   - [DomainRateLimiter](#domainratelimiter)
   - [Retry — Polly Resilience Pipeline](#retry--polly-resilience-pipeline)
   - [PoliteHandler](#politehandler)
6. [Channel Design & Back-pressure](#channel-design--back-pressure)
7. [Channel Completion Cascade](#channel-completion-cascade)
8. [Data Models](#data-models)
9. [Configuration Reference](#configuration-reference)
10. [Target URLs](#target-urls)
11. [How to Run](#how-to-run)
12. [Extending the Pipeline](#extending-the-pipeline)

---

## Architecture Overview

```
IEnumerable<string> (URLs)
        |
        v
+---------------------+
|   (1) URL Producer  |  SingleWriter . seals channel in finally
+---------------------+
        |  Channel<UrlItem>  Bounded(100) . FullMode=Wait
        v
+---------------------+
| (2) Downloader x4   |  I/O-bound . IHttpClientFactory (named "scraping")
|   + RateLimiter     |  2 req/s per domain
|   + Polly pipeline  |  Retry (exp. back-off) → Circuit Breaker
+---------------------+
        |  Channel<HtmlContent>  Bounded(50) . FullMode=Wait
        v
+---------------------+
| (3) Parser xN       |  CPU-bound . Task.Run per item
|   (ProcessorCount)  |  Regex: title . price (£/$) . availability
+---------------------+
        |  Channel<Product>  Bounded(200) . FullMode=Wait . SingleReader
        v
+---------------------+
| (4) Database Writer |  Batched flush . size(5) OR time(3 s)
+---------------------+
        |
        v
   Storage / DB
```

Each arrow is a **bounded channel**.
When a channel is full, the upstream `WriteAsync` awaits automatically —
this is **back-pressure** with zero extra code.

---

## Project Structure

```
ChannelsAdvancedUseCase/
|
+-- Program.cs                              Host setup + DI registration
+-- appsettings.json                        Default configuration (overridable via env vars)
|
+-- Core/
|   +-- Interfaces/
|   |   +-- IScrapingPipeline.cs            Contract for the pipeline (testable/swappable)
|   |   +-- IDomainRateLimiter.cs           Rate limiter contract (IAsyncDisposable)
|   +-- Models/
|       +-- UrlItem.cs                      URL + domain + retry count (CanRetry / WithRetry)
|       +-- HtmlContent.cs                  Downloaded HTML + source metadata
|       +-- Product.cs                      Extracted: name, price, availability
|
+-- Application/
|   +-- Configuration/
|   |   +-- PipelineConfig.cs               All tunable knobs in one place (IOptions<T>)
|   |   +-- PipelineConfigValidator.cs      IValidateOptions — throws at startup on bad config
|   +-- Pipeline/
|       +-- ScrapingPipeline.cs             Orchestrator — implements IScrapingPipeline
|       +-- Workers/
|           +-- UrlProducer.cs              Stage 1
|           +-- DownloaderWorker.cs         Stage 2  (Polly handles retries transparently)
|           +-- ParserWorker.cs             Stage 3
|           +-- DatabaseWriter.cs           Stage 4  (Interlocked-safe TotalWritten)
|
+-- Infrastructure/
|   +-- Http/
|   |   +-- PoliteHandler.cs               DelegatingHandler — injects User-Agent header
|   +-- RateLimiting/
|       +-- DomainRateLimiter.cs            Per-domain token-bucket (IDomainRateLimiter + IDisposable)
|
+-- Host/
    +-- Extensions/
    |   +-- ServiceCollectionExtensions.cs  AddScrapingPipeline() — wires all DI registrations
    +-- Services/
        +-- ScrapingService.cs              BackgroundService — owns the run lifecycle
```

---

## Dependency Injection & Hosting

The entry point is a minimal `Program.cs` that uses `Host.CreateDefaultBuilder`.
The host provides out-of-the-box:

| Feature                    | Provided by                                |
|----------------------------|--------------------------------------------|
| DI container               | `Microsoft.Extensions.DependencyInjection` |
| Structured console logging | `Microsoft.Extensions.Logging`             |
| Graceful shutdown (Ctrl+C) | `IHostApplicationLifetime`                 |
| Options + config binding   | `Microsoft.Extensions.Options` + `IConfiguration` |
| Named HTTP clients         | `Microsoft.Extensions.Http`                |
| HTTP resilience (Polly v8) | `Microsoft.Extensions.Http.Resilience`     |

### Registration flow

```
Program.cs
  └── services.AddScrapingPipeline(ctx.Configuration)
        |
        +-- services.Configure<PipelineConfig>(            bind from appsettings.json
        |       configuration.GetSection("PipelineConfig"))
        +-- services.AddSingleton<IValidateOptions         PipelineConfigValidator
        |       <PipelineConfig>, PipelineConfigValidator>   (throws at startup on bad config)
        +-- services.AddOptions<PipelineConfig>
        |       .ValidateOnStart()
        +-- services.AddHttpClient("scraping", ...)        named HttpClient via IHttpClientFactory
        |       .AddHttpMessageHandler                    PoliteHandler (User-Agent injection)
        |       .AddResilienceHandler("scraping-pipeline") Retry (exp. back-off) → Circuit Breaker (Polly v8)
        +-- services.AddSingleton<IDomainRateLimiter>      shared token-bucket rate limiter (DomainRateLimiter)
        +-- services.AddTransient<IScrapingPipeline,       ScrapingPipeline
        |           ScrapingPipeline>
        +-- services.AddHostedService<ScrapingService>     BackgroundService run lifecycle
```

### Service lifetimes

| Service                   | Lifetime    | Reason                                               |
|---------------------------|-------------|------------------------------------------------------|
| `PipelineConfig`          | Singleton   | Immutable after startup                              |
| `PipelineConfigValidator` | Singleton   | Validates config once at startup                     |
| `IDomainRateLimiter`      | Singleton   | Per-domain state must persist across pipeline runs; implements `IAsyncDisposable` |
| `IScrapingPipeline`       | Transient   | Creates fresh channels on every `RunAsync` call      |
| `ScrapingService`         | Hosted      | Managed by the generic host via `BackgroundService`  |

### `IScrapingPipeline` abstraction

```csharp
public interface IScrapingPipeline
{
    Task<int> RunAsync(IEnumerable<string> urls, CancellationToken cancellationToken);
}
```

`ScrapingPipeline` is the production implementation. In tests, swap it with a mock or
stub by registering a different class against the interface — no changes to `ScrapingService`.

### `BackgroundService` and graceful shutdown

`ScrapingService` inherits `BackgroundService` rather than implementing `IHostedService` directly.
This ensures the `stoppingToken` passed to `ExecuteAsync` is the correct one — it fires when the
host begins shutting down (Ctrl+C, SIGTERM, etc.), not just the startup timeout. The base class
`StopAsync` cancels `stoppingToken` and awaits `ExecuteAsync` up to `HostOptions.ShutdownTimeout`
(configured to 30 s) before force-killing.

```
Ctrl+C received
    → host calls BackgroundService.StopAsync(stoppingToken)
    → stoppingToken cancelled
    → pipeline.RunAsync observes cancellation
    → channels drain in order (completion cascade)
    → DatabaseWriter performs final flush
    → ExecuteAsync returns
    → host exits cleanly
```

---

## Pipeline Stages

### Stage 1 — URL Producer

**File:** [Application/Pipeline/Workers/UrlProducer.cs](Application/Pipeline/Workers/UrlProducer.cs)

```
IEnumerable<string>  -->  Channel<UrlItem>
```

- Iterates the input URL list and writes one `UrlItem` per URL.
- Extracts the **domain** from each URL (`Uri.Host`) so the rate limiter can bucket by domain.
- Calls `TryComplete()` in a `finally` block — guarantees the channel is sealed even if an
  exception or cancellation occurs, so downstream workers are never left waiting forever.
- Receives `ILogger<UrlProducer>` via constructor — any errors are structured-logged.

```
SingleWriter = true  ->  Channel skips thread-safe multi-writer overhead
```

---

### Stage 2 — Downloader Workers (I/O-bound)

**File:** [Application/Pipeline/Workers/DownloaderWorker.cs](Application/Pipeline/Workers/DownloaderWorker.cs)  
**Count:** `PipelineConfig.DownloaderWorkerCount` (default 4)

```
Channel<UrlItem>  -->  [HttpClient + RateLimiter + RetryPolicy]  -->  Channel<HtmlContent>
```

All worker instances **share the same** `ChannelReader<UrlItem>` — the channel distributes
work across them automatically. Each worker loop:

1. `ReadAllAsync` — awaits the next `UrlItem` from `urlChannel`.
2. `RateLimiter.WaitAsync(domain)` — blocks if this domain's token bucket is empty.
3. `httpClient.GetAsync` + `EnsureSuccessStatusCode` — the Polly resilience pipeline
   attached to the named client intercepts failures and retries with exponential back-off
   up to `MaxRetries` times before propagating.
4. Writes the resulting `HtmlContent` to `htmlChannel`.
5. On permanent failure (all Polly retries exhausted) — `logger.LogError` and skips; never crashes the worker.

> `OperationCanceledException` is explicitly re-thrown — it is the only exception that
> should propagate and unwind the pipeline. All others are swallowed per-URL.

---

### Stage 3 — Parser Workers (CPU-bound)

**File:** [Application/Pipeline/Workers/ParserWorker.cs](Application/Pipeline/Workers/ParserWorker.cs)  
**Count:** `PipelineConfig.ParserWorkerCount` (default `Environment.ProcessorCount`)

```
Channel<HtmlContent>  -->  [Regex x 3 via Task.Run]  -->  Channel<Product>
```

1. `ReadAllAsync` — awaits the next `HtmlContent`.
2. `Task.Run(() => Parse(content))` — offloads regex work to the **thread-pool**,
   keeping async scheduler threads free for I/O in the downloader stage.
3. Extracts three fields using pre-compiled `static readonly Regex` objects:

   | Field          | Pattern                | Notes                                              |
   |----------------|------------------------|----------------------------------------------------|
   | `Name`         | `<title>...</title>`   | Falls back to "Unknown"                            |
   | `Price`        | `[£$][\d,]+\.?\d*`     | Handles both pound and dollar; `[1..]` strips symbol |
   | `IsAvailable`  | `in[\s-]?stock`        | Case-insensitive                                   |

4. Writes the `Product` record to `productChannel`.

> `RegexOptions.Compiled` JIT-compiles each pattern to IL once at startup.
> All workers share the same static instances — zero per-call allocation overhead.

---

### Stage 4 — Database Writer

**File:** [Application/Pipeline/Workers/DatabaseWriter.cs](Application/Pipeline/Workers/DatabaseWriter.cs)  
**Count:** 1 (`SingleReader`)

```
Channel<Product>  -->  [Batch accumulator]  -->  Storage
```

Accumulates products and flushes when **either** condition is met first:

| Trigger          | Setting                      | Purpose                                        |
|------------------|------------------------------|------------------------------------------------|
| Batch full       | `DatabaseBatchSize = 5`      | Caps memory usage                              |
| Timer elapsed    | `DatabaseFlushInterval = 3s` | Prevents stale data at low throughput          |

After `productChannel` is sealed and drained, a final flush handles any remaining items.
All flush events are logged via `ILogger<DatabaseWriter>` with batch size and running total.

> Replace `FlushAsync` with a real call — e.g. EF Core `BulkInsertAsync`,
> Dapper `ExecuteAsync`, or `SqlBulkCopy`.

---

## Infrastructure

### DomainRateLimiter

**File:** [Infrastructure/RateLimiting/DomainRateLimiter.cs](Infrastructure/RateLimiting/DomainRateLimiter.cs)

Implements `IDomainRateLimiter` (declared in `Core/Interfaces/`) and ensures no single
domain receives more than `MaxRequestsPerDomainPerSecond` requests per second, regardless
of how many downloader workers are running. Registered as a **singleton** against the
`IDomainRateLimiter` interface so the token buckets persist across the entire application
lifetime and can be swapped in tests without changing `DownloaderWorker`.

```
Domain "books.toscrape.com"   ->  DomainBucket(SemaphoreSlim(2, 2))
Domain "quotes.toscrape.com"  ->  DomainBucket(SemaphoreSlim(2, 2))
        each replenished by a Timer every 1 second
```

**How it works (token bucket):**

```
Initial state:  [*][*]          <- 2 tokens available

Worker A calls WaitAsync  ->  [*][ ]   token consumed
Worker B calls WaitAsync  ->  [ ][ ]   token consumed

Worker C calls WaitAsync  ->  blocks (semaphore count = 0)
                                     ^
                         Timer fires after 1 s
                         Release(deficit = 2)
                          ->  [*][*]   bucket refilled
Worker C unblocks ---------------------------------------->
```

**Thread safety:** `ConcurrentDictionary<string, Lazy<DomainBucket>>` ensures each domain
creates exactly **one** bucket even when multiple workers race on the first request.

---

### Retry — Polly Resilience Pipeline

**Configured in:** [Host/Extensions/ServiceCollectionExtensions.cs](Host/Extensions/ServiceCollectionExtensions.cs)  
**Package:** `Microsoft.Extensions.Http.Resilience` (wraps Polly v8 `Polly.Core`)

Retry and circuit breaker logic is declared once on the named `"scraping"` `HttpClient` via
`AddResilienceHandler`. Both run transparently inside `HttpClient` —
`DownloaderWorker` calls `httpClient.GetAsync` directly and Polly intercepts failures:

```csharp
.AddResilienceHandler("scraping-pipeline", (builder, ctx) =>
{
    var config = ctx.ServiceProvider.GetRequiredService<IOptions<PipelineConfig>>().Value;

    builder.AddRetry(new HttpRetryStrategyOptions
    {
        MaxRetryAttempts = config.MaxRetries,        // from PipelineConfig
        Delay             = config.InitialRetryDelay,
        BackoffType       = DelayBackoffType.Exponential,
        UseJitter         = true,
        OnRetry = args => { /* logger.LogWarning(...) */ }
    });

    builder.AddCircuitBreaker(new HttpCircuitBreakerStrategyOptions
    {
        FailureRatio      = 0.5,
        MinimumThroughput = 3,
        SamplingDuration  = TimeSpan.FromSeconds(30),
        BreakDuration     = TimeSpan.FromSeconds(15),
        OnOpened  = args => { /* logger.LogWarning("Circuit open") */ },
        OnClosed  = args => { /* logger.LogInformation("Circuit closed") */ }
    });
});
```

**Retry back-off:**

```
attempt 1  ->  fail  ->  wait InitialRetryDelay (1 s)
attempt 2  ->  fail  ->  wait 2 s   (doubled)
attempt 3  ->  fail  ->  wait 4 s   (doubled)
attempt 4  ->  fail  ->  exception propagates (MaxRetries = 3 exhausted)
```

**Circuit breaker:** if ≥ 50 % of requests across a 30-second sampling window fail
(with at least 3 requests sampled), the circuit opens for 15 seconds — further requests
throw immediately without hitting the network, giving the target domain time to recover.
The circuit logs warnings on open and informational messages on close via `ILogger`.

`HttpRetryStrategyOptions` handles `HttpRequestException`, 5xx responses, 408, and 429
by default — no custom predicate needed for the standard scraping failure modes.

---

### PoliteHandler

**File:** [Infrastructure/Http/PoliteHandler.cs](Infrastructure/Http/PoliteHandler.cs)

A `DelegatingHandler` that injects a descriptive `User-Agent` header on every outgoing
request so server logs can identify the bot. It is registered as the primary handler on
the named `"scraping"` HTTP client via `IHttpClientFactory`:

```csharp
services.AddHttpClient("scraping", client => client.Timeout = TimeSpan.FromSeconds(30))
        .AddHttpMessageHandler(() => new PoliteHandler());
```

---

## Channel Design & Back-pressure

All three channels are **bounded** with `FullMode = BoundedChannelFullMode.Wait`.

| Channel          | Capacity | Writer hint    | Reader hint    |
|------------------|----------|----------------|----------------|
| `urlChannel`     | 100      | `SingleWriter` | multi-reader   |
| `htmlChannel`    | 50       | multi-writer   | multi-reader   |
| `productChannel` | 200      | multi-writer   | `SingleReader` |

`SingleWriter` / `SingleReader` are **performance hints** — the channel skips internal
synchronisation overhead. Only set them when exactly one writer/reader is used.

**Back-pressure cascade:**

```
Downloaders slow  ->  htmlChannel fills  ->  WriteAsync blocks
                          |
                   urlChannel fills  ->  Producer WriteAsync blocks
                          |
                   Memory stays bounded end-to-end
```

---

## Channel Completion Cascade

```csharp
// ScrapingPipeline.RunAsync
_ = allDownloaders.ContinueWith(_ => htmlChannel.Writer.TryComplete(),    TaskScheduler.Default);
_ = allParsers    .ContinueWith(_ => productChannel.Writer.TryComplete(), TaskScheduler.Default);
```

```
Producer         ->  TryComplete(urlChannel)        [finally]
                           |
Downloaders drain urlChannel -> exit
                           |
ContinueWith     ->  TryComplete(htmlChannel)
                           |
Parsers drain htmlChannel -> exit
                           |
ContinueWith     ->  TryComplete(productChannel)
                           |
DB Writer drains productChannel  ->  final flush  ->  done
```

`ContinueWith` fires on **success, fault, and cancellation** — downstream workers
are guaranteed to unblock and exit cleanly in every scenario.

---

## Data Models

```csharp
// Carries a URL through Stage 1 -> Stage 2
record UrlItem(string Url, string Domain, int RetryCount = 0)
{
    bool    CanRetry(int maxRetries) => RetryCount < maxRetries;
    UrlItem WithRetry()              => this with { RetryCount = RetryCount + 1 };
}

// Carries raw HTML through Stage 2 -> Stage 3
record HtmlContent(UrlItem Source, string Html, DateTimeOffset DownloadedAt);

// Final output written to storage
record Product(string Url, string Name, decimal Price, bool IsAvailable, DateTimeOffset ParsedAt);
```

All three are **immutable records** — safe to share across threads without locks or copies.
`UrlItem.CanRetry` / `WithRetry` keep retry logic inside the model and out of the worker.

---

## Configuration Reference

All settings live in [Application/Configuration/PipelineConfig.cs](Application/Configuration/PipelineConfig.cs).
They are bound from `appsettings.json` at startup via the options pattern and can be
overridden through environment variables without touching code:

```csharp
// Program.cs
services.AddScrapingPipeline(ctx.Configuration);

// appsettings.json  — or env var  PipelineConfig__MaxRetries=5
{
  "PipelineConfig": {
    "DownloaderWorkerCount": 4,
    "MaxRequestsPerDomainPerSecond": 2
  }
}
```

The optional `Action<PipelineConfig>` second parameter of `AddScrapingPipeline` applies a
`PostConfigure` override on top of the JSON/env values, useful in integration tests.

| Property                        | Default          | Description                                              |
|---------------------------------|------------------|----------------------------------------------------------|
| `DownloaderWorkerCount`         | `4`              | Concurrent HTTP workers. Raise for high-latency targets. |
| `ParserWorkerCount`             | `ProcessorCount` | Thread-pool workers for CPU-bound parsing.               |
| `UrlChannelCapacity`            | `100`            | Max buffered URLs before producer blocks.                |
| `HtmlChannelCapacity`           | `50`             | Max buffered HTML pages before downloaders block.        |
| `ProductChannelCapacity`        | `200`            | Max buffered products before parsers block.              |
| `MaxRequestsPerDomainPerSecond` | `2`              | Token-bucket refill rate per domain.                     |
| `MaxRetries`                    | `3`              | Retries after first failure. Total attempts = 1 + MaxRetries. |
| `InitialRetryDelay`             | `1 s`            | First back-off delay; doubles on each retry.             |
| `DatabaseBatchSize`             | `5`              | Flush when this many products accumulate.                |
| `DatabaseFlushInterval`         | `3 s`            | Flush after this interval even if batch is not full.     |

---

## Target URLs

The demo targets two scraping-practice sandboxes that explicitly permit automated access:

| Domain                 | URL pattern                     | Data extracted                          |
|------------------------|---------------------------------|-----------------------------------------|
| `books.toscrape.com`   | `/catalogue/page-{1..20}.html`  | Book title, pound price, stock status   |
| `quotes.toscrape.com`  | `/page/{1..10}/`                | Page title (no price — tests fallback)  |

Both are purpose-built for scraping practice and have no `robots.txt` restrictions.
Swap `GetUrls()` in [Host/Services/ScrapingService.cs](Host/Services/ScrapingService.cs) with any
`IEnumerable<string>` to point at a different source.

---

## How to Run

**Prerequisites:** .NET 10 SDK and internet access to reach `*.toscrape.com`

```bash
dotnet run --project ChannelsAdvancedUseCase
```

**Expected output (structured console logging):**

```
info: ChannelsAdvancedUseCase.Services.ScrapingService[0]
      Starting scraping pipeline | URLs: 30 | Domains: books.toscrape.com, quotes.toscrape.com

info: ChannelsAdvancedUseCase.Pipeline.DatabaseWriter[0]
      Flushed    5 products  |  Total: 5

info: ChannelsAdvancedUseCase.Pipeline.DatabaseWriter[0]
      Flushed    5 products  |  Total: 10
...
info: ChannelsAdvancedUseCase.Services.ScrapingService[0]
      Pipeline complete — 30 products stored in 12.55s
```

Press **Ctrl+C** at any time for a graceful shutdown — `IHostApplicationLifetime` drains
in-flight work and exits cleanly.

---

## Extending the Pipeline

| Goal                            | Where to change                                                                        |
|---------------------------------|----------------------------------------------------------------------------------------|
| Add more URLs or a site         | `GetUrls()` in `Host/Services/ScrapingService.cs`                                                |
| Override config without code    | `appsettings.json` or environment variables (bound via `IOptions<PipelineConfig>`)               |
| Plug in a real database         | `DatabaseWriter.FlushAsync` — replace stub with EF Core / Dapper                                |
| Adjust concurrency or rate      | `PipelineConfig` properties in `appsettings.json` or the optional configure action              |
| Change extraction logic         | `ParserWorker.Parse` — extend regex or add HtmlAgilityPack                                       |
| Swap the pipeline implementation| Register a different `IScrapingPipeline` in `Host/Extensions/ServiceCollectionExtensions.cs`    |
| Swap the rate limiter           | Register a different `IDomainRateLimiter` — `DownloaderWorker` depends on the interface         |
| Add de-duplication stage        | New `Channel<Product>` + filter worker between Stage 3 and Stage 4                              |
| Persist failures for retry      | Catch in `DownloaderWorker` and write to a dead-letter `Channel<UrlItem>`                       |
| Write unit tests                | Inject a mock `IScrapingPipeline` into `ScrapingService`; no real HTTP needed                   |
