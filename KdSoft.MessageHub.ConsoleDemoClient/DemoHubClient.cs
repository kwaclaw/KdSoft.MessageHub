using KdSoft.MessageHub.Client;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.ConsoleDemoClient
{
    class DemoHubClient: MessageHubClient<object>
    {
        public DemoHubClient(string topic, HubClientOptions options, IHttpClientFactory httpClientFactory, ILogger<MessageHubClient<object>> logger)
            : base(topic, options, httpClientFactory, logger) {
        }
    }
}
