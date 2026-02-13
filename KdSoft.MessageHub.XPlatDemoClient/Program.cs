using System.Threading.Tasks;
using Avalonia;
using KdSoft.MessageHub.Client;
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
                    services.Configure<HubClientOptions>(options);
                    services.AddHttpClient(DemoHubClient.DefaultHttpClientName);
                    services.AddSingleton<DemoHubClientFactory>();
                    services.AddHostedService<DemoClientService>();
                });
            var host = hostBuilder.Build();

            _ = host.StartAsync();

            // Start the Avalonia UI on the main thread
            BuildAvaloniaApp().StartWithClassicDesktopLifetime(args);

            // Ensure the host shuts down when the UI exits
            await host.StopAsync();
        }

        // Avalonia configuration, don't remove; also used by visual designer.
        public static AppBuilder BuildAvaloniaApp()
            => AppBuilder.Configure<App>()
                .UsePlatformDetect()
                .WithInterFont()
                .LogToTrace();
    }
}
