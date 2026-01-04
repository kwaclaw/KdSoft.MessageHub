using System.Collections.Immutable;

namespace KdSoft.MessageHub.Abstractions
{
    public class TopicBase<T> where T : TopicBase<T>, new()
    {
        ImmutableHashSet<string> _subscriptions = ImmutableHashSet.Create<string>();

        protected TopicBase() { }

        public TopicBase(string topicPath) {
            this.TopicPath = topicPath;
        }

        public static T Create(string topic) {
            var result = new T();
            result.TopicPath = topic;
            return result;
        }

        public string TopicPath { get; private set; } = string.Empty;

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
