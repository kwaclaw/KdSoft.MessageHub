
using KdSoft.MessageHub.Client;
using KdSoft.MessageHub.ConsoleDemoClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var hostBuilder = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) => {
        var op = context.Configuration.GetSection("HubClientOptions");
        services.Configure<HubClientOptions>(context.Configuration.GetSection("HubClientOptions"));
        services.AddHttpClient(DemoHubClient.DefaultHttpClientName);
        services.AddSingleton<DemoHubClientFactory>();
        services.AddHostedService<DemoClientService>();
    });

var host = hostBuilder.Build();

await host.RunAsync();

