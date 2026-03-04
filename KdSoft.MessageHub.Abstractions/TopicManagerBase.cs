using KdSoft.MessageHub.Shared;
using VDS.Common.Tries;

namespace KdSoft.MessageHub.Abstractions
{
    public abstract class TopicManagerBase<M, S, T>
        where S : notnull, SubscriptionBase<M>
        where T : TopicBase<T>, new()
    {
        protected readonly Trie<string, string, T> _topics;
        protected readonly SubscriptionManagerBase<M, S> _subscriptionManager;

        public TopicManagerBase(SubscriptionManagerBase<M, S> subscriptionManager) {
            _topics = new Trie<string, string, T>(GetKeybits) {
                KeyBitComparer = this.KeyBitComparer,
            };
            this._subscriptionManager = subscriptionManager;
        }

        /// <summary>
        /// Splits the specified topic string into an array of key segments.
        /// </summary>
        /// <param name="topic">The topic string to be split into key segments. Cannot be null or empty.</param>
        /// <returns>An array of strings containing the key segments derived from the topic.
        /// The array will be empty if the topic does not contain any valid segments.</returns>
        protected abstract string[] GetKeybits(string topic);

        /// <summary>
        /// Gets the comparer used to determine the order of key bits represented as strings.
        /// </summary>
        /// <remarks>The comparer returned by this property is used for sorting or comparing key bits in
        /// scenarios where their order is significant. Implementations may provide custom comparison logic to support
        /// specific ordering requirements.</remarks>
        protected abstract IComparer<string> KeyBitComparer { get; }

        /// <summary>
        /// Retrieves the active subscriptions associated with the specified topic.
        /// </summary>
        /// <remarks>Subscriptions that are no longer valid are automatically removed from the topic
        /// during enumeration. Only active subscriptions are returned.</remarks>
        /// <param name="topic">The topic for which to retrieve subscriptions. Cannot be null.</param>
        /// <returns>An enumerable collection of active subscriptions for the specified topic. The collection may be empty if
        /// there are no active subscriptions.</returns>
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

        /// <summary>
        /// Retrieves the subscription associated with the specified topic and subscription identifier, if it exists.
        /// </summary>
        /// <remarks>If the subscription identifier exists in the topic but is not found in the
        /// subscription manager, the identifier is removed from the topic's subscription list.</remarks>
        /// <param name="topic">The topic from which to retrieve the subscription.</param>
        /// <param name="subscriberId">The identifier of the subscription to retrieve.</param>
        /// <returns>The subscription associated with the specified topic and identifier, or null if no such subscription exists.</returns>
        protected S? GetSubscription(T topic, string subscriberId) {
            var snapshot = topic.GetSubscriptions();
            if (snapshot.Contains(subscriberId)) {
                if (_subscriptionManager.TryGet(subscriberId, out var subscription)) {
                    return subscription;
                }
                topic.RemoveSubscription(subscriberId);
            }
            return null;
        }


        /// <summary>
        /// Retrieves the active subscriptions associated with the specified topic.
        /// </summary>
        /// <param name="topicBits">The topic bits for which to retrieve subscriptions. Cannot be null.</param>
        /// <returns>An enumerable collection of active subscriptions for the specified topic. The collection may be empty if
        /// there are no active subscriptions.</returns>
        public IEnumerable<S> GetExactSubscriptions(string[] topicBits) {
            var topicNode = _topics.Find(topicBits);
            if (topicNode?.Value is null)
                return [];
            return GetSubscriptions(topicNode.Value);
        }

        /// <summary>
        /// Retrieves the subscription that exactly matches the given topic bits and subscriber ID.
        /// </summary>
        /// <param name="topicBits">The topic bits to match.</param>
        /// <param name="subscriberId">The subscriber ID to match.</param>
        /// <returns>The subscription that exactly matches the given topic bits and subscriber ID, or null if no such subscription exists.</returns>
        public S? GetExactSubscription(string[] topicBits, string subscriberId) {
            var topicNode = _topics.Find(topicBits);
            if (topicNode?.Value is null)
                return null;
            return GetSubscription(topicNode.Value, subscriberId);
        }

        /// <summary>
        /// Enumerates all subscriptions associated with the specified topic and its ancestor topics.
        /// </summary>
        /// <remarks>The method yields subscriptions registered at each level of the topic hierarchy,
        /// starting from the root and proceeding to the specified topic. This allows callers to retrieve both direct
        /// and inherited subscriptions for a given topic path.</remarks>
        /// <param name="topicBits">An array of strings representing the segments of the topic path. Each element corresponds to a level in the
        /// topic hierarchy. Cannot be null.</param>
        /// <returns>An enumerable collection of tuples, where each tuple contains a subscription and the "over-matched" topic path
        /// (child topics) as an array segment. These extra segements of the topic path can be used as event names for Server Sent Events.</returns>
        public IEnumerable<(S, ArraySegment<string>)> GetSubscriptions(string[] topicBits) {
            for (int i = 0; i < topicBits.Length; i++) {
                var ancestorTopicBits = new ArraySegment<string>(topicBits, 0, i + 1);
                var ancestorTopicNode = _topics.Find(ancestorTopicBits);
                if (ancestorTopicNode?.Value is null)
                    continue;
                var childTopicBits = new ArraySegment<string>(topicBits, i + 1, topicBits.Length - i - 1);
                foreach (var subscription in GetSubscriptions(ancestorTopicNode.Value)) {
                    yield return (subscription, childTopicBits);
                }
                continue;
            }
        }


        /// <summary>
        /// Retrieves all subscriptions that match the given topic bits and subscriber ID.
        /// </summary>
        /// <param name="topicBits">The topic bits to match.</param>
        /// <param name="subscriberId">The subscriber ID to match.</param>
        /// <returns>An enumerable collection of tuples, where each tuple contains a subscription and the "over-matched" topic path
        /// (child topics) as an array segment. These extra segements of the topic path can be used as event names for Server Sent Events.</returns>
        public IEnumerable<(S, ArraySegment<string>)> GetSubscriptions(string[] topicBits, string subscriberId) {
            for (int i = 0; i < topicBits.Length; i++) {
                var ancestorTopicBits = new ArraySegment<string>(topicBits, 0, i + 1);
                var ancestorTopicNode = _topics.Find(ancestorTopicBits);
                if (ancestorTopicNode?.Value is null)
                    continue;
                var ancestorSubscription = GetSubscription(ancestorTopicNode.Value, subscriberId);
                if (ancestorSubscription is not null) {
                    var childTopicBits = new ArraySegment<string>(topicBits, i + 1, topicBits.Length - i - 1);
                    yield return (ancestorSubscription, childTopicBits);
                }
            }
        }

        /// <summary>
        /// Retrieves all subscriptions that match the given topic, depending on arguments.
        /// </summary>
        /// <param name="topic">The topic to match.</param>
        /// <param name="exact">If true, only subscriptions that exactly match the given topic will be returned,
        /// otherwise all subscriptions that match the topic or any of its ancestor topics will be returned.</param>
        /// <param name="subscriberId">If provided, only subscriptions with the given subscriber ID will be returned.</param>
        /// <returns>An enumerable collection of tuples, where each tuple contains a subscription and the corresponding topic
        /// path as an array segment. Each subscription is paired with the topic segment at which it is registered.</returns>
        public IEnumerable<(S, ArraySegment<string>)> GetSubscriptions(string topic, bool exact = false, string? subscriberId = null) {
            var topicBits = GetKeybits(topic);
            if (subscriberId is null) {
                return exact
                    ? GetExactSubscriptions(topicBits).Select(s => (s, ArraySegment<string>.Empty))
                    : GetSubscriptions(topicBits);
            }
            else if (exact) {
                var subscription = GetExactSubscription(topicBits, subscriberId);
                if (subscription is not null) {
                    return [(subscription, ArraySegment<string>.Empty)];
                }
                return [];
            }
            return GetSubscriptions(topicBits, subscriberId);
        }

        /// <summary>
        /// Registers a subscription for the specified topic and subscriber ID.
        /// </summary>
        /// <param name="topic">The topic to subscribe to. Leading and trailing slashes will be trimmed.</param>
        /// <param name="subscriberId">The ID of the subscriber.</param>
        /// <param name="inactivityPeriod">The inactivity period for the subscription.</param>
        /// <param name="isAbsoluteTimeout">Whether the timeout is absolute.</param>
        /// <returns></returns>
        public S SubscribeTopic(string topic, string subscriberId, TimeSpan? inactivityPeriod = null, bool? isAbsoluteTimeout = null) {
            topic = topic.Trim('/'); // trim leading and trailing slashes, as they do not affect the topic path
            var topicNode = _topics.MoveToNode(topic);  // calls GetKeyBits() implicitly
            topicNode.Value ??= TopicBase<T>.Create(topic);

            var subscription = _subscriptionManager.ActivateSubscription(subscriberId, inactivityPeriod, isAbsoluteTimeout);
            topicNode.Value.AddSubscription(subscriberId);
            return subscription;
        }

        /// <summary>
        /// For a given topic we want to deliver the message to all subscriptions that match this topic or any of its ancestors.
        /// A subscription that matches a sub-topic of the given topic should not receive the message.
        /// </summary>
        /// <param name="exact">If true, only subscriptions that exactly match the given topic will receive the message,
        /// subscriptions that match an ancestor topic will not receive the message.</param>
        /// <param name="msg">The message to send.</param>
        /// <param name="topic">The topic to send the message to.</param>
        /// <param name="recipientId">If provided, only the subscriptions with the given subscriber ID will receive the message.</param>
        /// <remarks>
        /// The message will not be sent back to the sender, if the sender is known via the message correlation sender ID.
        /// If <paramref name="exact"/> is false (default), then this means that if a message is sent to a topic, only
        /// subscriptions that are listening to that topic or an ancestor topic, but not any sub-topics, will receive the message.
        /// Example:
        /// - Subscription A subscribes to topic "sports/winter/ski"
        /// - Subscription B subscribes to topic "sports/winter"
        /// - Subscription C subscribes to topic "sports"
        /// Then, if a message is sent to "sports/winter", only Subscription B and C will receive the message.
        /// Or, if a message is sent to "sports/winter/ski", Subscription A, B, and C will receive the message.
        /// Or, if a message is sent to "sports", only Subscription C will receive the message.
        /// Or, if a message is sent to "sports/summer", only Subscription C will receive the message.
        /// </remarks>
        public List<(S, bool)> TryWriteMessage<P>(string topic, Message<P> msg, bool exact = false, string? recipientId = null) {
            var result = new List<(S, bool)>();
            var sender = msg.Correlation?.Sender;
            foreach (var (subscription, topicBits) in GetSubscriptions(topic, exact, recipientId)) {
                // do not send the message back to the sender
                if (subscription.SubscriberId == sender)
                    continue;
                var written = subscription.TryWriteMessage(_subscriptionManager.TopicMessage(topicBits, msg));
                result.Add((subscription, written));
            }
            return result;
        }

        /// <inheritdoc cref="TryWriteMessage{P}"/>
        public async Task<List<S>> WriteMessageAsync<P>(string topic, Message<P> msg, bool exact = false, string? recipientId = null) {
            List<Task>? taskList = null;
            var result = new List<S>();
            var sender = msg.Correlation?.Sender;
            foreach (var (subscription, topicBits) in GetSubscriptions(topic, exact, recipientId)) {
                // do not send the message back to the sender
                if (subscription.SubscriberId == sender)
                    continue;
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
