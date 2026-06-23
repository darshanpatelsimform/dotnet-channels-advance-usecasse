using ChannelsAdvancedUseCase.Application.Configuration;
using ChannelsAdvancedUseCase.Application.Pipeline;
using ChannelsAdvancedUseCase.Core.Interfaces;
using ChannelsAdvancedUseCase.Host.Services;
using ChannelsAdvancedUseCase.Infrastructure.Http;
using ChannelsAdvancedUseCase.Infrastructure.RateLimiting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;

namespace ChannelsAdvancedUseCase.Host.Extensions;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddScrapingPipeline(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<PipelineConfig>? configure = null)
    {
        // Bind from appsettings.json / environment variables first,
        // then apply any in-code overrides via PostConfigure.
        services.Configure<PipelineConfig>(configuration.GetSection("PipelineConfig"));

        if (configure is not null)
            services.PostConfigure<PipelineConfig>(configure);

        // Validate config eagerly at startup — throws before the pipeline runs.
        services.AddSingleton<IValidateOptions<PipelineConfig>, PipelineConfigValidator>();
        services.AddOptions<PipelineConfig>().ValidateOnStart();

        // Named HTTP client: PoliteHandler injects User-Agent via AddHttpMessageHandler
        // so IHttpClientFactory retains full control of the primary HttpClientHandler
        // (connection-pool rotation, DNS TTL, etc.).
        // Polly resilience pipeline: retry → circuit breaker (outer → inner).
        services.AddHttpClient("scraping", client =>
            client.Timeout = TimeSpan.FromSeconds(30))
            .AddHttpMessageHandler(() => new PoliteHandler())
            .AddResilienceHandler("scraping-pipeline", (builder, ctx) =>
            {
                var config = ctx.ServiceProvider
                    .GetRequiredService<IOptions<PipelineConfig>>().Value;
                var logger = ctx.ServiceProvider
                    .GetRequiredService<ILoggerFactory>()
                    .CreateLogger("ScrapingResilience");

                // Retry with exponential back-off + jitter (outermost — wraps the circuit breaker).
                builder.AddRetry(new HttpRetryStrategyOptions
                {
                    MaxRetryAttempts = config.MaxRetries,
                    Delay            = config.InitialRetryDelay,
                    BackoffType      = DelayBackoffType.Exponential,
                    UseJitter        = true,
                    OnRetry = args =>
                    {
                        var url    = args.Outcome.Result?.RequestMessage?.RequestUri;
                        var reason = args.Outcome.Exception?.Message
                                     ?? args.Outcome.Result?.StatusCode.ToString();
                        logger.LogWarning(
                            "Retry {Attempt}/{MaxRetries} — {Url}: {Reason}",
                            args.AttemptNumber + 1, config.MaxRetries, url, reason);
                        return default;
                    }
                });

                // Circuit breaker (innermost — trips when a domain is consistently down).
                // Opens after ≥50 % failures in a 30-second window (min 3 requests sampled).
                // Stays open for 15 seconds before allowing a single probe request.
                builder.AddCircuitBreaker(new HttpCircuitBreakerStrategyOptions
                {
                    FailureRatio      = 0.5,
                    MinimumThroughput = 3,
                    SamplingDuration  = TimeSpan.FromSeconds(30),
                    BreakDuration     = TimeSpan.FromSeconds(15),
                    OnOpened = args =>
                    {
                        logger.LogWarning(
                            "Circuit breaker opened for {Duration}s — too many failures",
                            args.BreakDuration.TotalSeconds);
                        return default;
                    },
                    OnClosed = _ =>
                    {
                        logger.LogInformation("Circuit breaker closed — requests resuming");
                        return default;
                    }
                });
            });

        services.AddSingleton<IDomainRateLimiter>(sp =>
        {
            var config = sp.GetRequiredService<IOptions<PipelineConfig>>().Value;
            return new DomainRateLimiter(config.MaxRequestsPerDomainPerSecond);
        });

        services.AddTransient<IScrapingPipeline, ScrapingPipeline>();

        services.AddHostedService<ScrapingService>();

        return services;
    }
}
