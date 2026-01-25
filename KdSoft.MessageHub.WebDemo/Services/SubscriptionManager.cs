using System.Text.Json;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.WebDemo.Services
{
    public class SubscriptionManager: HubSubscriptionManager<ServerSentEvent, Subscription>
    {
        public SubscriptionManager(
            TimeSpan keepAlivePeriod,
            ILoggerFactory loggerFactory,
            JsonSerializerOptions options,
            TimeSpan inactivityPeriod
        ) : base(keepAlivePeriod, loggerFactory, options, inactivityPeriod) {
            //
        }

        protected override Subscription CreateSubscription(string subscriberId, TimeSpan inactivityPeriod, bool isAbsoluteTimeout) {
            return new Subscription(subscriberId, inactivityPeriod, isAbsoluteTimeout, _loggerFactory.CreateLogger<Subscription>(), null);
        }
    }
}
