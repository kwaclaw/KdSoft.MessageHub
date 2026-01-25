using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.Abstractions
{
    public abstract class SubscriptionManagerBase<M, S>: IDisposable where S : notnull, SubscriptionBase<M>
    {
        readonly Timer _lifeCycleTimer;
        protected readonly ConcurrentDictionary<string, S> _subscriptions;
        protected readonly TimeSpan _inactivityPeriod;
        protected readonly bool _isAbsoluteTimeout;

        public SubscriptionManagerBase(TimeSpan keepAlivePeriod, TimeSpan inactivityPeriod, bool isAbsoluteTimeout) {
            this._inactivityPeriod = inactivityPeriod;
            this._isAbsoluteTimeout = isAbsoluteTimeout;
            _subscriptions = new ConcurrentDictionary<string, S>();
            _lifeCycleTimer = new Timer(ProcessLifeCycle, this, keepAlivePeriod, keepAlivePeriod);
        }

        public void Dispose() {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing) {
            foreach (var entry in _subscriptions) {
                entry.Value.TryComplete();
            }
            if (disposing) {
                _lifeCycleTimer?.Dispose();
            }
        }

        public abstract M KeepAliveMessage();
        public abstract M CloseMessage();
        public abstract M TopicMessage<P>(IReadOnlyList<string> topicBits, Message<P> msg) where P : class;

        protected abstract S CreateSubscription(string subscriberId, TimeSpan inactivityPeriod, bool isAbsoluteTimeout);

        public virtual S ActivateSubscription(string subscriberId, TimeSpan? inactivityPeriod, bool? isAbsoluteTimeout) {
            var result = _subscriptions.GetOrAdd(subscriberId, key => {
                var subscription = CreateSubscription(
                    subscriberId, inactivityPeriod ?? this._inactivityPeriod, isAbsoluteTimeout ?? this._isAbsoluteTimeout);
                subscription.Completion.ContinueWith((tsk) => {
                    _subscriptions.TryRemove(key, out var _);
                });
                // on creation initialize the time stamp
                subscription.Used();
                return subscription;
            });
            return result;
        }

        public bool TryGet(string subscriberId, [MaybeNullWhen(false)] out S subscription) {
            if (_subscriptions.TryGetValue(subscriberId, out var sub)) {
                subscription = sub;
                return true;
            }
            subscription = default;
            return false;
        }

        public void ProcessLifeCycle(object? state) {
            foreach (var entry in _subscriptions) {
                var subscription = entry.Value;
                // integer subtraction is immune to rollover, e.g. unchecked(int.MaxValue + y) - (int.MaxValue - x) = y + x;
                // Environment.TickCount rolls over from int.Maxvalue to int.MinValue!
                var deltaMSecs = Environment.TickCount - subscription.TimeStamp;
                var inactivityMSecs = subscription.InactivityPeriod.TotalMilliseconds;
                if (deltaMSecs < inactivityMSecs) {
                    subscription.TryWriteMessage(KeepAliveMessage());
                }
                else {
                    _subscriptions.TryRemove(entry.Key, out var _);
                    subscription.TryWriteMessage(CloseMessage());
                }
            }
        }
    }
}
