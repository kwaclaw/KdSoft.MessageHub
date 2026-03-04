using KdSoft.MessageHub.Client;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KdSoft.MessageHub.ConsoleDemoClient
{
    class DemoHubClientFactory
    {
        readonly ILoggerFactory _loggerFactory;
        readonly IOptions<HubClientOptions> _options;
        readonly IHttpClientFactory _httpClientFactory;

        public DemoHubClientFactory(IOptions<HubClientOptions> options, IHttpClientFactory httpClientFactory, ILoggerFactory loggerFactory) {
            this._options = options;
            this._httpClientFactory = httpClientFactory;
            this._loggerFactory = loggerFactory;
        }

        public DemoHubClient CreateHubClient(string name, string topic) {
            var optionsClone = _options.Value.Clone(name);
            return new DemoHubClient(topic, optionsClone, _httpClientFactory, _loggerFactory.CreateLogger<DemoHubClient>());
        }
    }
}
