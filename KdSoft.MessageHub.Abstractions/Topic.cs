using System.Collections.Immutable;

namespace KdSoft.MessageHub.Abstractions
{
    public abstract class Topic
    {
        ImmutableHashSet<string> _subscriptions = ImmutableHashSet.Create<string>();

        public Topic(string topicPath) {
            this.TopicPath = topicPath;
        }

        public string TopicPath { get; }

        internal bool AddSubscription(string subscriptionId) {
            return ImmutableInterlocked.Update(ref _subscriptions, (set) => set.Add(subscriptionId));
        }

        internal bool RemoveSubscription(string subscriptionId) {
            return ImmutableInterlocked.Update(ref _subscriptions, (set) => set.Remove(subscriptionId));
        }

        public IReadOnlySet<string> GetSubscriptions() {
            return _subscriptions;
        }
    }
}
