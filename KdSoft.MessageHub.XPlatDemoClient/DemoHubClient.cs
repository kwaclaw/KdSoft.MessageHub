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

        string _name = "";
        public string Name {
            get => _name;
            private set {
                _name = value;
                _subIdFile = string.Format(SubIdFileTemplate, value);
            }
        }

        public override string? SubscriberId {
            get => File.Exists(_subIdFile) ? File.ReadAllText(_subIdFile) : null;
            set => File.WriteAllText(_subIdFile, value);
        }

        public DemoHubClientOptions Clone(string name) {
            var result = (DemoHubClientOptions)MemberwiseClone();
            result.Name = name;
            return result;
        }
    }
}
