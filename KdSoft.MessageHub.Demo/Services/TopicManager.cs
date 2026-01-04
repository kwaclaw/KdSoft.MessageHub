using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.Demo.Services
{
    public class TopicManager: HubTopicManager<ServerSentEvent, Subscription, Topic>
    {
        public TopicManager(SubscriptionManager subscriptionManager) : base(subscriptionManager) {
        }
    }
}
