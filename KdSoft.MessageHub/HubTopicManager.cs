using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub
{
    public abstract class HubTopicManager<M, S, T>(SubscriptionManagerBase<M, S> subscriptionManager): TopicManagerBase<M, S, T>(subscriptionManager)
        where M : ServerSentEvent, new()
        where S : HubSubscription<M>
        where T : TopicBase<T>, new()
    {
        /// <inheritdoc cref="TopicManagerBase{M, S, T}.GetKeybits(string)" />
        /// <remarks>This implementation of the GetKeybits method splits the topic string using the topic separator defined in HubConstants.
        /// It removes any empty entries from the resulting array, ensuring that only valid key segments are returned.</remarks>
        protected override string[] GetKeybits(string topic) {
            return topic.Split(HubConstants.TopicSeparator, StringSplitOptions.RemoveEmptyEntries);
        }

        /// <inheritdoc cref="TopicManagerBase{M, S, T}.KeyBitComparer" />
        /// <remarks>This implementation of the KeyBitComparer property returns a string comparer that is culture-specific and case-insensitive.</remarks>
        protected override IComparer<string> KeyBitComparer => StringComparer.CurrentCultureIgnoreCase;
    }
}
