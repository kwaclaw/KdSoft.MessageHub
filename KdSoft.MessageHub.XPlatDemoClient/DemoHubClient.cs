using KdSoft.MessageHub.Client;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    class DemoHubClient: MessageHubClient<object>
    {
        public DemoHubClient(string topic, DemoHubClientOptions options, IHttpClientFactory httpClientFactory, ILogger<DemoHubClient> logger)
            : base(topic, options, httpClientFactory, logger) {
        }
    }

    class DemoHubClientOptions: HubClientOptions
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
