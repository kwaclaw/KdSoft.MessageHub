using Avalonia;
using Avalonia.Controls.ApplicationLifetimes;
using Avalonia.Controls.Documents;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    class DemoClientService: BackgroundService
    {
        const string LastEventIdFile = @"C:\Temp\XPlatDemoClientLastEventId-{0}.txt";

        readonly ILogger<DemoClientService> _logger;
        readonly DemoHubClientFactory _factory;

        public DemoClientService(DemoHubClientFactory factory, ILogger<DemoClientService> logger) {
            this._factory = factory;
            this._logger = logger;
        }

        static MainWindow? GetMainWindow() {
            if (Application.Current?.ApplicationLifetime is IClassicDesktopStyleApplicationLifetime desktopLifetime) {
                return desktopLifetime.MainWindow as MainWindow;
            }
            return null;
        }
        static string? GetLastEventId(string client) {
            var file = string.Format(LastEventIdFile, client);
            return File.Exists(file) ? File.ReadAllText(file) : null;
        }

        static void SetLastEventId(string client, string value) {
            var file = string.Format(LastEventIdFile, client);
            File.WriteAllText(file, value);
        }

        static void WriteUIText(string text) {
            Avalonia.Threading.Dispatcher.UIThread.InvokeAsync(() => {
                var mainWindow = GetMainWindow();
                var textBlockLines = mainWindow?.MyTextBlock.Inlines;
                if (textBlockLines != null && !string.IsNullOrEmpty(text)) {
                    textBlockLines.Add(new Run(text));
                    textBlockLines.Add(new LineBreak());
                }
            });
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken) {
            var summerHubClient = _factory.CreateHubClient("summer", "sports/summer");
            var winterHubClient = _factory.CreateHubClient("winter", "sports/winter");
            var notificationClient = _factory.CreateHubClient("notification", "sports/notification");

            var summerTask = await summerHubClient.Connect(false, GetLastEventId("summer"), stoppingToken);

            winterHubClient.RegisterApi("book", async (message, ct) => {
                var receivedMsg = message?.ToString();
                WriteUIText($"Received book event: {receivedMsg}");
                await Task.Delay(100, ct); //simulate some work
                return $"Answer to '{receivedMsg}'";
            });
            winterHubClient.RegisterApi("ski", async (message, ct) => {
                var receivedMsg = message?.ToString();
                WriteUIText($"Received ski event: {receivedMsg}");
                await Task.Delay(200, ct); //simulate some work
                return null;
            });
            winterHubClient.MessageReceived += (subtopic, message) => {
                var receivedMsg = message?.Payload?.ToString();
                WriteUIText($"Received {subtopic} event: {receivedMsg}");
            };
            var winterTask = await winterHubClient.Connect(false, GetLastEventId("winter"), stoppingToken);

            notificationClient.MessageReceived += (subtopic, message) => {
                var receivedMsg = message?.Payload?.ToString();
                WriteUIText($"Received {subtopic} notification: {receivedMsg}");
            };
            var notificationTask = await notificationClient.Connect(false, GetLastEventId("notification"), stoppingToken);

            var lastEventId = await summerTask.ConfigureAwait(false);
            SetLastEventId("summer", lastEventId ?? string.Empty);

            lastEventId = await winterTask.ConfigureAwait(false);
            SetLastEventId("winter", lastEventId ?? string.Empty);

            lastEventId = await notificationTask.ConfigureAwait(false);
            SetLastEventId("notification", lastEventId ?? string.Empty);
        }
    }
}
