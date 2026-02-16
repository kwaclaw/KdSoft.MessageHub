using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub
{
    public abstract class HubTopicManager<M, S, T>(SubscriptionManagerBase<M, S> subscriptionManager): TopicManagerBase<M, S, T>(subscriptionManager)
        where M : ServerSentEvent, new()
        where S : HubSubscription<M>
        where T : TopicBase<T>, new()
    {
        protected override string[] GetKeybits(string topic) {
            return topic.Split(HubConstants.TopicSeparator, StringSplitOptions.RemoveEmptyEntries);
        }
    }
}
