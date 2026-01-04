using KdSoft.MessageHub.Shared;
using VDS.Common.Tries;

namespace KdSoft.MessageHub.Abstractions
{
    public abstract class TopicManagerBase<M, S, T>
        where S: notnull, SubscriptionBase<M>
        where T : TopicBase<T>, new()
    {
        protected readonly Trie<string, string, T> _topics;
        protected readonly SubscriptionManagerBase<M, S> _subscriptionManager;

        public TopicManagerBase(SubscriptionManagerBase<M, S> subscriptionManager) {
            _topics = new Trie<string, string, T>(GetKeybits);
            this._subscriptionManager = subscriptionManager;
        }

        //TODO match subscriptions on topic path and IsMatch method
        // see https://www.nuget.org/packages/VDS.Common <-- small and focused
        // see https://www.nuget.org/packages/Nethereum.Merkle.Patricia

        protected abstract string[] GetKeybits(string topic);

        protected IEnumerable<S> GetSubscriptions(T topic) {
            var snapshot = topic.GetSubscriptions();
            foreach (var subscriberId in snapshot) {
                if (_subscriptionManager.TryGet(subscriberId, out var subscription)) {
                    if (subscription != null)
                        yield return subscription;
                    continue;
                }
                topic.RemoveSubscription(subscriberId);
            }
        }

        public S SubscribeTopic(string topic, string subscriberId, TimeSpan? inactivityPeriod = null, bool isAbsoluteTimeout = false) {
            var subscription = _subscriptionManager.ActivateSubscription(subscriberId, inactivityPeriod, isAbsoluteTimeout);
            var topicNode = _topics.MoveToNode(topic);
            if (topicNode.Value is null) {
                topicNode.Value = TopicBase<T>.Create(topic);
            }
            topicNode.Value.AddSubscription(subscriberId);
            return subscription;
        }

        /// <summary>
        /// Returns all scubscriptions that match the given topic or any of its ancestor topics.
        /// </summary>
        protected IEnumerable<(S, ArraySegment<string>)> GetSubscriptions(string topic) {
            var topicBits = GetKeybits(topic);
            for (int i = 0; i < topicBits.Length; i++) {
                var ancestorTopicBits = new ArraySegment<string>(topicBits, 0, i + 1);
                var ancestorTopicNode = _topics.Find(ancestorTopicBits);
                if (ancestorTopicNode?.Value is null)
                    continue;
                var ancestorSubscriptions = GetSubscriptions(ancestorTopicNode.Value);
                foreach (var subscription in ancestorSubscriptions) {
                    yield return (subscription, ancestorTopicBits);
                }
            }
        }

        /// <summary>
        /// For a given topic we want to deliver the message to all subscriptions that match this topic or any of its ancestors.
        /// A subscription that matches a sub-topic of the given topic should not receive the message.
        /// </summary>
        /// <remarks>
        /// This means that if a message is sent to a topic, only subscriptions that are directly
        /// listening to that topic (and not any sub-topics) will receive the message.
        /// Example:
        /// - Subscription A subscribes to topic "sports/winter/ski"
        /// - Subscription B subscribes to topic "sports/winter"
        /// - Subscription C subscribes to topic "sports"
        /// Then, if a message is sent to "sports/winter", only Subscription B and C will receive the message.
        /// Or, if a message is sent to "sports/winter/ski", Subscription A, B, and C will receive the message.
        /// Or, if a message is sent to "sports", only Subscription C will receive the message.
        /// Or, if a message is sent to "sports/summer", only Subscription C will receive the message.
        /// </remarks>
        public List<(S, bool)> TryWriteMessage<P>(string topic, Message<P> msg) where P : class {
            var result = new List<(S, bool)>();
            foreach (var (subscription, topicBits) in GetSubscriptions(topic)) {
                var written = subscription.TryWriteMessage(_subscriptionManager.TopicMessage(topicBits, msg));
                result.Add((subscription, written));
            }
            return result;
        }

        /// <summary>
        /// For a given topic we want to deliver the message to all subscriptions that match this topic or any of its ancestors.
        /// A subscription that matches a sub-topic of the given topic should not receive the message.
        /// </summary>
        public async Task<List<S>> WriteMessageAsync<P>(string topic, Message<P> msg) where P : class {
            List<Task>? taskList = null;
            var result = new List<S>();
            foreach (var (subscription, topicBits) in GetSubscriptions(topic)) {
                var valueTask = subscription.WriteMessageAsync(_subscriptionManager.TopicMessage<P>(topicBits, msg));
                result.Add(subscription);
                if (!valueTask.IsCompleted) {
                    taskList ??= [];
                    taskList.Add(valueTask.AsTask());
                }
            }
            if (taskList != null)
                await Task.WhenAll(taskList);
            return result;
        }
    }
}
