using ChannelsAdvancedUseCase.Host.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((ctx, services) =>
    {
        // Give the pipeline up to 30 s to drain before the host force-kills it.
        services.Configure<HostOptions>(opts =>
            opts.ShutdownTimeout = TimeSpan.FromSeconds(30));

        // PipelineConfig is read from appsettings.json / environment variables.
        // Pass ctx.Configuration so the extension can bind the "PipelineConfig" section.
        services.AddScrapingPipeline(ctx.Configuration);
    })
    .Build();

await host.RunAsync();
