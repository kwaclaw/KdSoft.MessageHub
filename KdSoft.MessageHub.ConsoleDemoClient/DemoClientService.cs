using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.ConsoleDemoClient
{
    class DemoClientService: BackgroundService
    {
        readonly ILogger<DemoClientService> _logger;
        readonly DemoHubClientFactory _factory;

        public DemoClientService(DemoHubClientFactory factory, ILogger<DemoClientService> logger) {
            this._factory = factory;
            this._logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken) {
            var summerHubClient = _factory.CreateHubClient("sports/summer");
            var winterHubClient = _factory.CreateHubClient("sports/winter");

            await summerHubClient.Connect(false, stoppingToken);

            winterHubClient.RegisterApi("book", async (message, ct) => {
                _logger.LogInformation("Received book event: {message}", message?.ToString());
                await Task.Delay(100, ct); //simulate some work
                return $"Answer to '{message?.ToString()}'";
            });
            winterHubClient.RegisterApi("ski", async (message, ct) => {
                _logger.LogInformation("Received ski event: {message}", message?.ToString());
                await Task.Delay(200, ct); //simulate some work
                return null;
            });
            await winterHubClient.Connect(false, stoppingToken);

            while (!stoppingToken.IsCancellationRequested) {
                _logger.LogInformation("Working at: {time}", DateTimeOffset.Now);
                await Task.Delay(1000, stoppingToken);


                string? line = Console.ReadLine();
                if (line == null || line.Equals("exit", StringComparison.OrdinalIgnoreCase))
                    break;

                try {
                    if (line.StartsWith("?")) {
                        var result = await winterHubClient.ReturnCallAsync("question", line, cancelToken: stoppingToken).ConfigureAwait(false);
                        Console.WriteLine("Response: " + result);
                    }
                    else {
                        await winterHubClient.VoidCallAsync("", line, cancelToken: stoppingToken).ConfigureAwait(false);
                    }
                }
                catch (Exception ex) {
                    Console.WriteLine(ex);
                }
            }
        }
    }
}
