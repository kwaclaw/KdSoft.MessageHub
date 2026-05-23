using Avalonia;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    class Program
    {
        // Initialization code. Don't use any Avalonia, third-party APIs or any
        // SynchronizationContext-reliant code before AppMain is called: things aren't initialized
        // yet and stuff might break.
        public static async Task Main(string[] args) {
            var hostBuilder = Host.CreateDefaultBuilder(args)
                .ConfigureServices((context, services) => {
                    var options = context.Configuration.GetSection("HubClientOptions");
                    services.Configure<DemoHubClientOptions>(options);
                    services.AddHttpClient(DemoHubClient.DefaultHttpClientName);
                    services.AddSingleton<DemoHubClientFactory>();
                    services.AddSingleton<DemoClientService>();
                    services.AddHostedService(sp => sp.GetRequiredService<DemoClientService>());
                });
            var host = hostBuilder.Build();

            _ = host.StartAsync();

            // Start the Avalonia UI on the main thread
            var appBuilder = BuildAvaloniaApp(host).StartWithClassicDesktopLifetime(args);

            // Ensure the host shuts down when the UI exits
            await host.StopAsync();
        }

        // Avalonia configuration, don't remove; also used by visual designer.
        public static AppBuilder BuildAvaloniaApp(IHost host)
            => AppBuilder.Configure(() => new App { ServiceProvider = host.Services })
                .UsePlatformDetect()
                .WithInterFont()
                .LogToTrace();

        // This overload is used by the visual designer.
        public static AppBuilder BuildAvaloniaApp()
            => AppBuilder.Configure<App>()
                .UsePlatformDetect()
                .WithInterFont()
                .LogToTrace();
    }
}
