using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography.X509Certificates;
using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.Abstractions
{
    public abstract class SubscriptionManager<M>: IDisposable
    {
        readonly Timer _lifeCycleTimer;
        protected readonly ConcurrentDictionary<string, Subscription<M>> _subscriptions;
        protected readonly TimeSpan _inactivityPeriod;

        public SubscriptionManager(TimeSpan keepAlivePeriod, TimeSpan inactivityPeriod) {
            this._inactivityPeriod = inactivityPeriod;
            _subscriptions = new ConcurrentDictionary<string, Subscription<M>>();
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

        protected abstract S CreateSubscription<S>(string subscriberId, TimeSpan? inactivityPeriod, bool isAbsoluteTimeout) where S : notnull, Subscription<M>;

        public virtual S ActivateSubscription<S>(string subscriberId, TimeSpan? queueInactivityPeriod) where S : notnull, Subscription<M> {
            var result = _subscriptions.GetOrAdd(subscriberId, key => {
                var queue = CreateSubscription<S>(subscriberId, queueInactivityPeriod, queueInactivityPeriod.HasValue);
                queue.Completion.ContinueWith((tsk) => {
                    _subscriptions.TryRemove(key, out var _);
                });
                queue.Used();
                return queue;
            });
            return (S)result;
        }

        public bool TryGet<Q>(string subscriberId, [MaybeNullWhen(false)] out Q queue) where Q : Subscription<M> {
            if (_subscriptions.TryGetValue(subscriberId, out var mq)) {
                queue = (Q)mq;
                return true;
            }
            queue = default;
            return false;
        }

        public void ProcessLifeCycle(object? state) {
            var globalInactivityMSecs = this._inactivityPeriod.TotalMilliseconds;
            foreach (var entry in _subscriptions) {
                var subscription = entry.Value;
                // integer subtraction is immune to rollover, e.g. unchecked(int.MaxValue + y) - (int.MaxValue - x) = y + x;
                // Environment.TickCount rolls over from int.Maxvalue to int.MinValue!
                var deltaMSecs = Environment.TickCount - subscription.TimeStamp;
                var inactivityMSecs = subscription.InactivityPeriod?.TotalMilliseconds ?? globalInactivityMSecs;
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
