using System.Text.Json;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.WebDemo.Services
{
    public class SubscriptionManager: HubSubscriptionManager<ServerSentEvent, Subscription>
    {
        public SubscriptionManager(TimeSpan keepAlivePeriod, TimeSpan inactivityPeriod, ILoggerFactory loggerFactory, JsonSerializerOptions options) : base(keepAlivePeriod, inactivityPeriod, loggerFactory, options) {
        }

        protected override Subscription CreateSubscription(string subscriberId, TimeSpan? inactivityPeriod, bool isAbsoluteTimeout) {
            return new Subscription(subscriberId, inactivityPeriod, isAbsoluteTimeout, _loggerFactory.CreateLogger<Subscription>(), null);
        }
    }
}
