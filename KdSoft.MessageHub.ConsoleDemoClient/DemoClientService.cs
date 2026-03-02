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

            var summerTask = await summerHubClient.Connect(false, null, stoppingToken);

            winterHubClient.RegisterApi("book", async (message, ct) => {
                Console.WriteLine("Received book event: {0}", message?.ToString());
                await Task.Delay(100, ct); //simulate some work
                return $"Answer to '{message?.ToString()}'";
            });
            winterHubClient.RegisterApi("ski", async (message, ct) => {
                Console.WriteLine("Received ski event: {0}", message?.ToString());
                await Task.Delay(200, ct); //simulate some work
                return null;
            });
            winterHubClient.MessageReceived += (subtopic, message) => {
                Console.WriteLine("Received {0} event: {1}", subtopic, message?.Payload?.ToString());
            };
            var winterTask = await winterHubClient.Connect(false, null, stoppingToken);

            while (!stoppingToken.IsCancellationRequested) {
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

            var lastEventId = await summerTask.ConfigureAwait(false);
            Console.WriteLine($"Last summer event id: {lastEventId}");

            lastEventId = await winterTask.ConfigureAwait(false);
            Console.WriteLine($"Last winter event id: {lastEventId}");
        }
    }
}
