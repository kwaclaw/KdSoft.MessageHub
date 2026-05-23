using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    public class DemoHubClientFactory
    {
        readonly ILoggerFactory _loggerFactory;
        readonly IOptions<DemoHubClientOptions> _options;
        readonly IHttpClientFactory _httpClientFactory;

        public DemoHubClientFactory(IOptions<DemoHubClientOptions> options, IHttpClientFactory httpClientFactory, ILoggerFactory loggerFactory) {
            this._options = options;
            this._httpClientFactory = httpClientFactory;
            this._loggerFactory = loggerFactory;
        }

        public DemoHubClient CreateHubClient(string name, string topic) {
            var optionsClone = (DemoHubClientOptions)_options.Value.Clone(name);
            return new DemoHubClient(topic, optionsClone, _httpClientFactory, _loggerFactory.CreateLogger<DemoHubClient>());
        }
    }
}
