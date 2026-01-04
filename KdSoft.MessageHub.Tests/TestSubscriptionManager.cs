using System.Text.Json;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.Tests
{
    public class TestSubscriptionManager: HubSubscriptionManager<ServerSentEvent, TestSubscription>
    {
        public TestSubscriptionManager(TimeSpan keepAlivePeriod, TimeSpan inactivityPeriod, ILoggerFactory loggerFactory, JsonSerializerOptions options) : base(keepAlivePeriod, inactivityPeriod, loggerFactory, options) {
        }

        protected override TestSubscription CreateSubscription(string subscriberId, TimeSpan? inactivityPeriod, bool isAbsoluteTimeout) {
            return new TestSubscription(subscriberId, inactivityPeriod, isAbsoluteTimeout, _loggerFactory.CreateLogger<TestSubscription>(), null);
        }
    }
}
