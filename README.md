# .NET Channels — Advanced Use Case

A production-pattern **distributed web-scraping pipeline** built entirely on
`System.Threading.Channels` in **.NET 10** — no third-party orchestration framework.

This repository accompanies a blog post on advanced uses of `System.Threading.Channels`
and demonstrates how to compose a real, fault-tolerant, back-pressure-aware
producer/consumer system using only the BCL.

---

## What it demonstrates

- **Bounded channels** as the backbone of a multi-stage pipeline
- **Back-pressure** propagating automatically from sink to source
- **Per-domain rate limiting** via a token-bucket (`SemaphoreSlim` + `Timer`)
- **Exponential back-off retry + circuit breaker** via **Polly v8** (`Microsoft.Extensions.Http.Resilience`) on the named `HttpClient`
- **Batched writes** (size *or* time trigger) at the sink
- **Deterministic completion cascade** — every channel is sealed in order, even on cancellation
- **Graceful shutdown** on `Ctrl+C` via `BackgroundService` + `HostOptions.ShutdownTimeout`
- **`SingleWriter` / `SingleReader` hints** for lock-free fast paths
- Separation of **I/O-bound** work (downloaders) from **CPU-bound** work (parsers, via `Task.Run`)
- **Industry-standard layering** — DI, structured `ILogger<T>`, options pattern + `appsettings.json`, config validation (`IValidateOptions`), `IAsyncDisposable` on long-lived resources, thread-safe counters (`Interlocked`)

---

## Pipeline at a glance

```
URLs ──▶ (1) Producer ──▶ Channel<UrlItem>     [cap 100]
                              │
                              ▼
                  (2) Downloader workers ×4    (I/O-bound)
                      + DomainRateLimiter
                      + RetryPolicy
                              │
                              ▼
                       Channel<HtmlContent>    [cap 50]
                              │
                              ▼
              (3) Parser workers ×ProcessorCount  (CPU-bound)
                              │
                              ▼
                        Channel<Product>       [cap 200]
                              │
                              ▼
                    (4) Database Writer (batched: 5 items OR 3s)
```

Each arrow is a **bounded channel** — when full, upstream `WriteAsync` awaits,
which is exactly the back-pressure mechanism that keeps memory bounded end-to-end.

---

## Repository layout

```
ChannelsAdvancedUseCase.slnx                  Solution file
README.md                                     This file
ChannelsAdvancedUseCase/
├── ChannelsAdvancedUseCase.csproj            .NET 10 console app
├── Program.cs                                Host setup + DI registration
├── appsettings.json                          Default config (overridable via env vars)
├── README.md                                 Deep-dive design document
├── Core/
│   ├── Interfaces/
│   │   ├── IScrapingPipeline.cs              Pipeline contract (testable / swappable)
│   │   └── IDomainRateLimiter.cs             Rate limiter contract
│   └── Models/
│       ├── UrlItem.cs                        URL + domain + retry count (CanRetry / WithRetry)
│       ├── HtmlContent.cs                    Downloaded HTML + metadata
│       └── Product.cs                        Parsed product record
├── Application/
│   ├── Configuration/
│   │   ├── PipelineConfig.cs                 All tunable knobs (IOptions<T>)
│   │   └── PipelineConfigValidator.cs        Startup config validation (IValidateOptions)
│   └── Pipeline/
│       ├── ScrapingPipeline.cs               Implements IScrapingPipeline — wires channels + workers
│       └── Workers/
│           ├── UrlProducer.cs                Stage 1
│           ├── DownloaderWorker.cs           Stage 2
│           ├── ParserWorker.cs               Stage 3
│           └── DatabaseWriter.cs             Stage 4
├── Infrastructure/
│   ├── Http/
│   │   └── PoliteHandler.cs                  DelegatingHandler — User-Agent injection
│   └── RateLimiting/
│       └── DomainRateLimiter.cs              Per-domain token-bucket (IDomainRateLimiter + IDisposable)
└── Host/
    ├── Extensions/
    │   └── ServiceCollectionExtensions.cs    AddScrapingPipeline() DI wiring
    └── Services/
        └── ScrapingService.cs                BackgroundService — run lifecycle
```

For a stage-by-stage walkthrough — including the channel-completion cascade,
the token-bucket diagram, and the back-pressure model — see
[ChannelsAdvancedUseCase/README.md](ChannelsAdvancedUseCase/README.md).

---

## Requirements

- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
- Internet access (the demo hits the public scraping sandboxes
  `books.toscrape.com` and `quotes.toscrape.com`)

---

## How to run

From the repository root:

```bash
dotnet run --project ChannelsAdvancedUseCase
```

The host emits structured logs — you will see per-stage progress and a final summary:

```
info: ChannelsAdvancedUseCase.Services.ScrapingService[0]
      Starting scraping pipeline | URLs: 30 | Domains: books.toscrape.com, quotes.toscrape.com

info: ChannelsAdvancedUseCase.Pipeline.DatabaseWriter[0]
      Flushed    5 products  |  Total: 5
...
info: ChannelsAdvancedUseCase.Services.ScrapingService[0]
      Pipeline complete — 30 products stored in 12.55s
```

Press **Ctrl+C** at any time — `IHostApplicationLifetime` triggers a graceful drain,
every channel completes in order, and the database writer performs a final flush before exit.

---

## Tuning

All knobs live in [ChannelsAdvancedUseCase/Application/Configuration/PipelineConfig.cs](ChannelsAdvancedUseCase/Application/Configuration/PipelineConfig.cs).
They are set in `Program.cs` via the options pattern and can also be overridden through
`appsettings.json` or environment variables without changing code:

| Setting                          | Default                  | Effect                                  |
|----------------------------------|--------------------------|-----------------------------------------|
| `DownloaderWorkerCount`          | 4                        | Concurrent HTTP downloads               |
| `ParserWorkerCount`              | `ProcessorCount`         | Concurrent regex parsing tasks          |
| `UrlChannelCapacity`             | 100                      | Producer → downloader buffer            |
| `HtmlChannelCapacity`            | 50                       | Downloader → parser buffer              |
| `ProductChannelCapacity`         | 200                      | Parser → writer buffer                  |
| `MaxRequestsPerDomainPerSecond`  | 2                        | Token-bucket refill rate per domain     |
| `MaxRetries`                     | 3                        | Retry attempts per URL                  |
| `InitialRetryDelay`              | 1s                       | First back-off (doubles each attempt)   |
| `DatabaseBatchSize`              | 5                        | Flush trigger — size                    |
| `DatabaseFlushInterval`          | 3s                       | Flush trigger — time                    |

---

## Extending the pipeline

- **Real persistence** — replace `DatabaseWriter.FlushAsync` with EF Core
  `BulkInsertAsync`, Dapper `ExecuteAsync`, or `SqlBulkCopy`.
- **More stages** — insert another bounded channel between any two stages
  (e.g. an enrichment or deduplication step).
- **Different sources** — swap `UrlProducer` for a Kafka / queue / file reader;
  the rest of the pipeline is unchanged.
- **Observability** — all stages already use `ILogger<T>`; emit counters on
  `ChannelReader.Count` to visualize back-pressure in real time.
- **Unit testing** — inject a mock `IScrapingPipeline` into `ScrapingService`;
  the interface abstraction means no real HTTP or channels are needed in tests.
- **Config overrides** — set any `PipelineConfig` property in `appsettings.json`
  or via environment variable (e.g. `PipelineConfig__MaxRetries=5`); validated at startup.

---

## License

Sample / educational code provided as-is for the accompanying blog post.