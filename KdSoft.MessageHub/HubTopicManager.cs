using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub
{
    public abstract class HubTopicManager<M, S, T>: TopicManagerBase<M, S, T>
        where M : ServerSentEvent, new()
        where S : HubSubscription<M>
        where T : TopicBase<T>, new()
    {
        public HubTopicManager(SubscriptionManagerBase<M, S> subscriptionManager)
            : base(subscriptionManager) {
        }

        protected override string[] GetKeybits(string topic) {
            return topic.Split(HubConstants.TopicSeparator, StringSplitOptions.RemoveEmptyEntries);
        }
    }
}
