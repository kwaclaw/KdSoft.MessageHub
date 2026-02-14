using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Options;

namespace KdSoft.MessageHub.WebDemo.Services
{
    public class SubscriptionManager: HubSubscriptionManager<ServerSentEvent, Subscription>
    {
        public SubscriptionManager(
            IOptions<SubscriptionOptions> options,
            ILoggerFactory loggerFactory
        ) : base(options.Value.KeepAlivePeriod, loggerFactory, options.Value.JsonOptions, options.Value.InactivityPeriod) {
            //
        }

        protected override Subscription CreateSubscription(string subscriberId, TimeSpan inactivityPeriod, bool isAbsoluteTimeout) {
            return new Subscription(subscriberId, inactivityPeriod, isAbsoluteTimeout, _loggerFactory.CreateLogger<Subscription>(), null);
        }
    }
}
