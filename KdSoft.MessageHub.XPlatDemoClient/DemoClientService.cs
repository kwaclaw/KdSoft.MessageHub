using System.ComponentModel;
using Avalonia;
using Avalonia.Controls.ApplicationLifetimes;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    public class DemoClientService: BackgroundService, INotifyPropertyChanged
    {
        const string LastEventIdFile = @"C:\Temp\XPlatDemoClientLastEventId-{0}.txt";

        readonly ILogger<DemoClientService> _logger;
        readonly DemoHubClientFactory _factory;

        public event PropertyChangedEventHandler? PropertyChanged;

        Dictionary<string, DemoHubClient> SubscriptionsMap { get; } = new();

        public List<DemoHubClient> Subscriptions { get; private set; }

        public DemoClientService(DemoHubClientFactory factory, ILogger<DemoClientService> logger) {
            this._factory = factory;
            this._logger = logger;
            this.Subscriptions = new List<DemoHubClient>();
        }

        public ILogger Logger => _logger;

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

        public Task<string>? StartSubscription(string normalizedTopic, CancellationToken cancellationToken = default) {
            if (SubscriptionsMap.ContainsKey(normalizedTopic)) {
                return null;
            }

            var chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
            var randomName = Random.Shared.GetString(chars.AsSpan(), 9);
            var hubClient = _factory.CreateHubClient(randomName, normalizedTopic);
            SubscriptionsMap[normalizedTopic] = hubClient;
            // change property value to new instance for property change notification to work
            Subscriptions = new List<DemoHubClient>(SubscriptionsMap.Values);
            PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(Subscriptions)));

            var lastEventId = GetLastEventId(randomName);
            hubClient.StoppingTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var task = hubClient.StartAsync(lastEventId, hubClient.StoppingTokenSource.Token);
            return task.ContinueWith(t => {
                var eventId = t.Result;
                SetLastEventId(randomName, eventId ?? string.Empty);
                return eventId ?? "";
            }, cancellationToken);
        }

        public void StopSubscription(string normalizedTopic) {
            if (SubscriptionsMap.TryGetValue(normalizedTopic, out var hubClient)) {
                hubClient.StoppingTokenSource?.Cancel();
                if (SubscriptionsMap.Remove(normalizedTopic)) {
                    // change property value to new instance for property change notification to work
                    Subscriptions = new List<DemoHubClient>(SubscriptionsMap.Values);
                    PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(Subscriptions)));
                }
            }
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken) {
            // The service doesn't have any background work to do, so we just wait until cancellation is requested.
        }
    }
}
