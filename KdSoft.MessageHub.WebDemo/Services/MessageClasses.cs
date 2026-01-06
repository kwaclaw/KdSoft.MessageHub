using System.Threading.Channels;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.WebDemo.Services
{
    public class Subscription: HubSubscription<ServerSentEvent>
    {
        public Subscription(string subscriberId, TimeSpan? inactivityPeriod, bool isAbsoluteTimeout, ILogger<Subscription> logger, Channel<ServerSentEvent>? channel = null) :
            base(subscriberId, inactivityPeriod, isAbsoluteTimeout, logger, channel) {
        }
    }

    public class Topic: TopicBase<Topic>
    {
    }
}
