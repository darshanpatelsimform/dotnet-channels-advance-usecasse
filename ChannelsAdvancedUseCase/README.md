# Distributed Web Scraping Pipeline

A production-pattern web scraper built with **`System.Threading.Channels`** in .NET 10.
The system processes URLs through four isolated stages connected by bounded channels,
demonstrating back-pressure, per-domain rate limiting, exponential back-off retry, and
batched database writes - all without a third-party framework.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Pipeline Stages](#pipeline-stages)
   - [Stage 1 - URL Producer](#stage-1--url-producer)
   - [Stage 2 - Downloader Workers](#stage-2--downloader-workers-io-bound)
   - [Stage 3 - Parser Workers](#stage-3--parser-workers-cpu-bound)
   - [Stage 4 - Database Writer](#stage-4--database-writer)
4. [Infrastructure](#infrastructure)
   - [DomainRateLimiter](#domainratelimiter)
   - [RetryPolicy](#retrypolicy)
5. [Channel Design & Back-pressure](#channel-design--back-pressure)
6. [Channel Completion Cascade](#channel-completion-cascade)
7. [Data Models](#data-models)
8. [Configuration Reference](#configuration-reference)
9. [Target URLs](#target-urls)
10. [How to Run](#how-to-run)
11. [Extending the Pipeline](#extending-the-pipeline)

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
| (2) Downloader x4   |  I/O-bound . shared HttpClient
|   + RateLimiter     |  2 req/s per domain . 3 retries w/ back-off
|   + RetryPolicy     |
+---------------------+
        |  Channel<HtmlContent>  Bounded(50) . FullMode=Wait
        v
+---------------------+
| (3) Parser xN       |  CPU-bound . Task.Run per item
|   (ProcessorCount)  |  Regex: title . price (PS/dollar) . availability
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
When a channel is full, the upstream `WriteAsync` awaits automatically -
this is **back-pressure** with zero extra code.

---

## Project Structure

```
ChannelsAdvancedUseCase/
|
+-- Program.cs                        Entry point, config, PoliteHandler
|
+-- Configuration/
|   +-- PipelineConfig.cs             All tunable knobs in one place
|
+-- Models/
|   +-- UrlItem.cs                    URL + domain + retry count
|   +-- HtmlContent.cs                Downloaded HTML + source metadata
|   +-- Product.cs                    Extracted: name, price, availability
|
+-- Infrastructure/
|   +-- DomainRateLimiter.cs          Per-domain token-bucket (SemaphoreSlim + Timer)
|   +-- RetryPolicy.cs                Generic exponential back-off helper
|
+-- Pipeline/
    +-- ScrapingPipeline.cs           Orchestrator - wires channels + workers
    +-- UrlProducer.cs                Stage 1
    +-- DownloaderWorker.cs           Stage 2
    +-- ParserWorker.cs               Stage 3
    +-- DatabaseWriter.cs             Stage 4
```

---

## Pipeline Stages

### Stage 1 - URL Producer

**File:** `Pipeline/UrlProducer.cs`

```
IEnumerable<string>  -->  Channel<UrlItem>
```

- Iterates the input URL list and writes one `UrlItem` per URL.
- Extracts the **domain** from each URL (`Uri.Host`) so the rate limiter can bucket by domain.
- Calls `TryComplete()` in a `finally` block - guarantees the channel is sealed even if an
  exception or cancellation occurs, so downstream workers are never left waiting forever.

```
SingleWriter = true  ->  Channel skips thread-safe multi-writer overhead
```

---

### Stage 2 - Downloader Workers (I/O-bound)

**File:** `Pipeline/DownloaderWorker.cs`  
**Count:** `PipelineConfig.DownloaderWorkerCount` (default 4)

```
Channel<UrlItem>  -->  [HttpClient + RateLimiter + RetryPolicy]  -->  Channel<HtmlContent>
```

All worker instances **share the same** `ChannelReader<UrlItem>` - the channel distributes
work across them automatically. Each worker loop:

1. `ReadAllAsync` - awaits the next `UrlItem` from `urlChannel`.
2. `RateLimiter.WaitAsync(domain)` - blocks if this domain's token bucket is empty.
3. `RetryPolicy.ExecuteAsync` - calls `HttpClient.GetAsync` + `EnsureSuccessStatusCode`.
   On a 4xx/5xx response, retries with exponential back-off up to `MaxRetries` times.
4. Writes the resulting `HtmlContent` to `htmlChannel`.
5. On permanent failure (all retries exhausted) - logs and skips; never crashes the worker.

> `OperationCanceledException` is explicitly re-thrown - it is the only exception that
> should propagate and unwind the pipeline. All others are swallowed per-URL.

---

### Stage 3 - Parser Workers (CPU-bound)

**File:** `Pipeline/ParserWorker.cs`  
**Count:** `PipelineConfig.ParserWorkerCount` (default `Environment.ProcessorCount`)

```
Channel<HtmlContent>  -->  [Regex x 3 via Task.Run]  -->  Channel<Product>
```

1. `ReadAllAsync` - awaits the next `HtmlContent`.
2. `Task.Run(() => Parse(content))` - offloads regex work to the **thread-pool**,
   keeping async scheduler threads free for I/O in the downloader stage.
3. Extracts three fields using pre-compiled `static readonly Regex` objects:

   | Field        | Pattern              | Notes                                              |
   |--------------|----------------------|----------------------------------------------------|
   | `Name`       | `<title>...</title>` | Falls back to "Unknown"                            |
   | `Price`      | `[PS$][\d,]+\.?\d*`  | Handles both pound and dollar; [1..] strips symbol |
   | `IsAvailable`| `in[\s-]?stock`      | Case-insensitive                                   |

4. Writes the `Product` record to `productChannel`.

> `RegexOptions.Compiled` JIT-compiles each pattern to IL once at startup.
> All workers share the same static instances - zero per-call allocation overhead.

---

### Stage 4 - Database Writer

**File:** `Pipeline/DatabaseWriter.cs`  
**Count:** 1 (`SingleReader`)

```
Channel<Product>  -->  [Batch accumulator]  -->  Storage
```

Accumulates products and flushes when **either** condition is met first:

| Trigger          | Setting                   | Purpose                            |
|------------------|---------------------------|------------------------------------|
| Batch full       | `DatabaseBatchSize = 5`   | Caps memory usage                  |
| Timer elapsed    | `DatabaseFlushInterval = 3s` | Prevents stale data at low throughput |

After `productChannel` is sealed and drained, a final flush handles any remaining items.

> Replace `FlushAsync` with a real call - e.g. EF Core `BulkInsertAsync`,
> Dapper `ExecuteAsync`, or `SqlBulkCopy`.

---

## Infrastructure

### DomainRateLimiter

**File:** `Infrastructure/DomainRateLimiter.cs`

Ensures no single domain receives more than `MaxRequestsPerDomainPerSecond` requests per
second, regardless of how many downloader workers are running.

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
Worker C unblocks ---------------------------------------------->
```

**Thread safety:** `ConcurrentDictionary<string, Lazy<DomainBucket>>` ensures each domain
creates exactly **one** bucket even when multiple workers race on the first request.

---

### RetryPolicy

**File:** `Infrastructure/RetryPolicy.cs`

Generic static helper - works with any `Func<Task<T>>`.

```
attempt 0  ->  fail  ->  wait 1 s
attempt 1  ->  fail  ->  wait 2 s   (doubled)
attempt 2  ->  fail  ->  wait 4 s   (doubled)
attempt 3  ->  fail  ->  exception propagates (maxRetries = 3 exhausted)
```

The `when` clause on the `catch` block lets the last attempt propagate naturally -
no extra `if` or re-throw required:

```csharp
catch (Exception ex) when (attempt < maxRetries && !cancellationToken.IsCancellationRequested)
```

---

## Channel Design & Back-pressure

All three channels are **bounded** with `FullMode = BoundedChannelFullMode.Wait`.

| Channel          | Capacity | Writer hint    | Reader hint    |
|------------------|----------|----------------|----------------|
| `urlChannel`     | 100      | `SingleWriter` | multi-reader   |
| `htmlChannel`    | 50       | multi-writer   | multi-reader   |
| `productChannel` | 200      | multi-writer   | `SingleReader` |

`SingleWriter` / `SingleReader` are **performance hints** - the channel skips internal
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

`ContinueWith` fires on **success, fault, and cancellation** - downstream workers
are guaranteed to unblock and exit cleanly in every scenario.

---

## Data Models

```csharp
// Carries a URL through Stage 1 -> Stage 2
record UrlItem(string Url, string Domain, int RetryCount = 0);

// Carries raw HTML through Stage 2 -> Stage 3
record HtmlContent(UrlItem Source, string Html, DateTimeOffset DownloadedAt);

// Final output written to storage
record Product(string Url, string Name, decimal Price, bool IsAvailable, DateTimeOffset ParsedAt);
```

All three are **immutable records** - safe to share across threads without locks or copies.

---

## Configuration Reference

All settings live in `Configuration/PipelineConfig.cs` and are applied in `Program.cs`.

| Property                       | Default          | Description                                             |
|-------------------------------|------------------|---------------------------------------------------------|
| `DownloaderWorkerCount`        | `4`              | Concurrent HTTP workers. Raise for high-latency targets.|
| `ParserWorkerCount`            | `ProcessorCount` | Thread-pool workers for CPU-bound parsing.              |
| `UrlChannelCapacity`           | `100`            | Max buffered URLs before producer blocks.               |
| `HtmlChannelCapacity`          | `50`             | Max buffered HTML pages before downloaders block.       |
| `ProductChannelCapacity`       | `200`            | Max buffered products before parsers block.             |
| `MaxRequestsPerDomainPerSecond`| `2`              | Token-bucket refill rate per domain.                    |
| `MaxRetries`                   | `3`              | Retries after first failure. Total = 1 + MaxRetries.    |
| `InitialRetryDelay`            | `1 s`            | First back-off delay; doubles on each retry.            |
| `DatabaseBatchSize`            | `5`              | Flush when this many products accumulate.               |
| `DatabaseFlushInterval`        | `3 s`            | Flush after this interval even if batch is not full.    |

---

## Target URLs

The demo targets two scraping-practice sandboxes that explicitly permit automated access:

| Domain                  | URL pattern                    | Data extracted                          |
|-------------------------|--------------------------------|-----------------------------------------|
| `books.toscrape.com`    | `/catalogue/page-{1..20}.html` | Book title, pound price, stock status   |
| `quotes.toscrape.com`   | `/page/{1..10}/`               | Page title (no price - tests fallback)  |

Both are purpose-built for scraping practice and have no `robots.txt` restrictions.
Swap `RealUrls()` in `Program.cs` with any `IEnumerable<string>` to point at a different source.

---

## How to Run

**Prerequisites:** .NET 10 SDK and internet access to reach `*.toscrape.com`

```bash
dotnet run --project ChannelsAdvancedUseCase
```

**Expected output:**

```
[Main] Distributed web-scraping pipeline
       URLs        : 30
       Domains     : books.toscrape.com, quotes.toscrape.com
       Downloaders : 4
       Parsers     : 12
       Rate limit  : 2 req/s per domain
       Max retries : 3

[DB Writer] Flushed    5 products  |  Total: 5
[DB Writer] Flushed    5 products  |  Total: 10
...
[Main] Done - 30 products stored in 12.55s
```

Press **Ctrl+C** at any time for a graceful shutdown - in-flight work drains before exit.

---

## Extending the Pipeline

| Goal                            | Where to change                                                              |
|---------------------------------|------------------------------------------------------------------------------|
| Add more URLs or a site         | `RealUrls()` in `Program.cs`                                                 |
| Plug in a real database         | `DatabaseWriter.FlushAsync` - replace stub with EF Core / Dapper             |
| Adjust concurrency or rate      | `PipelineConfig` properties                                                  |
| Change extraction logic         | `ParserWorker.Parse` - extend regex or add HtmlAgilityPack                   |
| Add de-duplication stage        | New `Channel<Product>` + filter worker between Stage 3 and Stage 4           |
| Persist failures for retry      | Catch in `DownloaderWorker` and write to a dead-letter `Channel<UrlItem>`    |
