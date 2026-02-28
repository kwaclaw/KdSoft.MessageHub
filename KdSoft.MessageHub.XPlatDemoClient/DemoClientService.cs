using Avalonia;
using Avalonia.Controls.ApplicationLifetimes;
using Avalonia.Controls.Documents;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    class DemoClientService: BackgroundService
    {
        readonly ILogger<DemoClientService> _logger;
        readonly DemoHubClientFactory _factory;

        public DemoClientService(DemoHubClientFactory factory, ILogger<DemoClientService> logger) {
            this._factory = factory;
            this._logger = logger;
        }

        MainWindow? GetMainWindow() {
            if (Application.Current?.ApplicationLifetime is IClassicDesktopStyleApplicationLifetime desktopLifetime) {
                return desktopLifetime.MainWindow as MainWindow;
            }
            return null;
        }

        void WriteUIText(string text) {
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
            var summerHubClient = _factory.CreateHubClient("sports/summer");
            var winterHubClient = _factory.CreateHubClient("sports/winter");
            var notificationClient = _factory.CreateHubClient("sports/notification");

            var summerTask = await summerHubClient.Connect(false, stoppingToken);

            winterHubClient.RegisterApi("book", async (message, ct) => {
                var receivedMsg = message?.ToString();
                WriteUIText($"Received book event: {receivedMsg}");
                await Task.Delay(100, ct); //simulate some work
                return $"Answer to '{receivedMsg}'";
            });
            winterHubClient.RegisterApi("ski", async (message, ct) => {
                var receivedMsg = message?.ToString();
                WriteUIText($"Received book event: {receivedMsg}");
                await Task.Delay(200, ct); //simulate some work
                return null;
            });
            winterHubClient.MessageReceived += (subtopic, message) => {
                var receivedMsg = message?.Payload?.ToString();
                WriteUIText($"Received {subtopic} event: {receivedMsg}");
            };
            var winterTask = await winterHubClient.Connect(false, stoppingToken);

            notificationClient.MessageReceived += (subtopic, message) => {
                var receivedMsg = message?.Payload?.ToString();
                WriteUIText($"Received {subtopic} notification: {receivedMsg}");
            };
            var notificationTask = await notificationClient.Connect(false, stoppingToken);

            await summerTask.ConfigureAwait(false);
            await winterTask.ConfigureAwait(false);
            await notificationTask.ConfigureAwait(false);
        }
    }
}
