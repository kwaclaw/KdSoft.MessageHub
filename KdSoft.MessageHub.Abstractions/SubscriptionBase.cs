using System.Threading.Channels;

namespace KdSoft.MessageHub.Abstractions
{
    public abstract class SubscriptionBase<M>(string subscriberId, TimeSpan inactivityPeriod, bool isAbsoluteTimeout, Channel<M>? channel = default)
    {
        readonly string _subscriberId = subscriberId;

        protected readonly Channel<M> _channel = channel ?? Channel.CreateUnbounded<M>();
        protected readonly TimeSpan _inactivityPeriod = inactivityPeriod;
        protected readonly bool _isAbsoluteTimeout = isAbsoluteTimeout;

        public string SubscriberId => _subscriberId;

        public TimeSpan InactivityPeriod => _inactivityPeriod;

        public bool IsAbsoluteTimeout => _isAbsoluteTimeout;

        public Task Completion => _channel.Reader.Completion;

        int _timeStamp;
        public int TimeStamp {
            get {
                Interlocked.MemoryBarrier();
                return _timeStamp;
            }
        }

        public void Used() {
            Interlocked.MemoryBarrier();
            _timeStamp = Environment.TickCount;
            Interlocked.MemoryBarrier();
        }

        public bool TryComplete(Exception? error = null) {
            return _channel.Writer.TryComplete(error);
        }

        public virtual bool TryWriteMessage(M msg) {
            return _channel.Writer.TryWrite(msg);
        }

        public virtual ValueTask WriteMessageAsync(M msg) {
            return _channel.Writer.WriteAsync(msg);
        }
    }
}
