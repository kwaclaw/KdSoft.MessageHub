using System.Collections.ObjectModel;
using KdSoft.MessageHub.Client;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    public class DemoHubClient: MessageHubClient<object>
    {
        readonly ILogger _localLogger;

        public DemoHubClient(string topic, DemoHubClientOptions options, IHttpClientFactory httpClientFactory, ILogger<DemoHubClient> logger)
            : base(topic, options, httpClientFactory, logger) {
            this._localLogger = logger;
        }

        public ObservableCollection<string> Messages { get; private set; } = new ObservableCollection<string>();

        public CancellationTokenSource? StoppingTokenSource { get; set; } = null;

        protected override void OnMessageReceived(string subtopic, Message<object>? message) {
            base.OnMessageReceived(subtopic, message);
            var receivedMsg = message?.Payload?.ToString() ?? "null";
            Messages.Add($"[{DateTime.Now}] Received message on subtopic '{subtopic}': {receivedMsg}");
        }

        public async void OneWay_Handler(string msg) {
            try {
                await this.VoidCallAsync("", msg).ConfigureAwait(false);
            }
            catch (Exception ex) {
                _localLogger.LogError(ex, "Error calling OneWay_Handler");
            }
        }

        async Task<object?> Api_Handler(string? subtopic, object? msg, string response, CancellationToken ct) {
            try {
                var receivedMsg = msg?.ToString();
                this.Messages.Add($"[{DateTime.Now}] Received two-way call on subtopic'{subtopic}': {receivedMsg}");
                await Task.Delay(100, ct); //simulate some work
                return response;
            }
            catch (Exception ex) {
                _localLogger.LogError(ex, "Error in Api_Handler");
                throw;
            }
        }

        public async void Register_Handler(string? registration) {
            try {
                switch (registration?.Split('/', 2)) {
                    case [var subtopic, var response]:
                        this.RegisterApi(subtopic ?? "", (msg, ct) => Api_Handler(subtopic, msg, response, ct));
                        break;
                    case [var response]:
                        this.RegisterApi("", (msg, ct) => Api_Handler("", msg, response, ct));
                        break;
                    default:
                        _localLogger.LogError($"Invalid register message: '{registration}'");
                        Messages.Add($"[{DateTime.Now}] Invalid register message: '{registration}'");
                        break;
                }
            }
            catch (Exception ex) {
                _localLogger.LogError(ex, "Error calling Register_Handler");
            }
        }

        public async void TwoWay_Handler(string? twoway) {
            try {
                object? response;
                string subtopic = "";
                switch (twoway?.Split('/', 2)) {
                    case [var st, var msg]:
                        subtopic = st;
                        response = await this.ReturnCallAsync(subtopic, msg).ConfigureAwait(false);
                        break;
                    case [var msg]:
                        response = await this.ReturnCallAsync("", msg).ConfigureAwait(false);
                        break;
                    default:
                        response = await this.ReturnCallAsync("", "").ConfigureAwait(false);
                        break;
                }

                Messages.Add($"[{DateTime.Now}] Received response on subtopic '{subtopic}': {response}");
            }
            catch (Exception ex) {
                _localLogger.LogError(ex, "Error calling TwoWay_Handler");
            }
        }
    }

    public class DemoHubClientOptions: HubClientOptions
    {
        const string SubIdFileTemplate = @"C:\Temp\XPlatDemoClientSubscriberId-{0}.txt";
        string _subIdFile = "";

        protected override void InitName(string value) {
            base.InitName(value);
            var validFileNameStr = string.Join("_", value.Split(Path.GetInvalidFileNameChars()));
            _subIdFile = string.Format(SubIdFileTemplate, validFileNameStr);
        }

        public override string? SubscriberId {
            get => File.Exists(_subIdFile) ? File.ReadAllText(_subIdFile) : null;
            set => File.WriteAllText(_subIdFile, value);
        }
    }
}
