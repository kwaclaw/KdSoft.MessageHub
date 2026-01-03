using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub
{
    public abstract class HubTopicManager<M, T>: TopicManager<M, T>
        where M : ServerSentEvent, new()
        where T : Topic<T>, new()
    {
        public HubTopicManager(SubscriptionManager<M> subscriptionManager)
            : base(subscriptionManager) {
        }

        protected override string[] GetKeybits(string topic) {
            return topic.Split(HubConstants.TopicSeparator, StringSplitOptions.RemoveEmptyEntries);
        }
    }
}
