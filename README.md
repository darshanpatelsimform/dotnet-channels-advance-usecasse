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
- **Exponential back-off retry** for transient HTTP failures
- **Batched writes** (size *or* time trigger) at the sink
- **Deterministic completion cascade** — every channel is sealed in order, even on cancellation
- **Graceful shutdown** on `Ctrl+C` via `CancellationTokenSource`
- **`SingleWriter` / `SingleReader` hints** for lock-free fast paths
- Separation of **I/O-bound** work (downloaders) from **CPU-bound** work (parsers, via `Task.Run`)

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
├── Program.cs                                Entry point, config, PoliteHandler
├── README.md                                 Deep-dive design document
├── Configuration/
│   └── PipelineConfig.cs                     All tunable knobs
├── Models/
│   ├── UrlItem.cs                            URL + domain + retry count
│   ├── HtmlContent.cs                        Downloaded HTML + metadata
│   └── Product.cs                            Parsed product record
├── Infrastructure/
│   ├── DomainRateLimiter.cs                  Per-domain token-bucket
│   └── RetryPolicy.cs                        Generic exponential back-off
└── Pipeline/
    ├── ScrapingPipeline.cs                   Orchestrator — wires channels + workers
    ├── UrlProducer.cs                        Stage 1
    ├── DownloaderWorker.cs                   Stage 2
    ├── ParserWorker.cs                       Stage 3
    └── DatabaseWriter.cs                     Stage 4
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

You will see the configured pipeline parameters, live progress from each stage,
and a final summary line such as:

```
[Main] ✓ Done — 600 products stored in 18.42s
```

Press **Ctrl+C** at any time to trigger a graceful drain — every channel
completes in order and the database writer performs a final flush before exit.

---

## Tuning

All knobs live in [ChannelsAdvancedUseCase/Configuration/PipelineConfig.cs](ChannelsAdvancedUseCase/Configuration/PipelineConfig.cs)
and are populated from [ChannelsAdvancedUseCase/Program.cs](ChannelsAdvancedUseCase/Program.cs):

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
- **Observability** — add `ILogger` and emit counters on `ChannelReader.Count`
  to visualize back-pressure in real time.

---

## License

Sample / educational code provided as-is for the accompanying blog post.