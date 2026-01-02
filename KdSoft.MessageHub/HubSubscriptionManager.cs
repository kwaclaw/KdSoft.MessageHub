using System.Text.Json;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub
{
    public abstract class HubSubscriptionManager<M>: SubscriptionManager<M>
        where M : ServerSentEvent, new()
    {
        protected readonly ILoggerFactory _loggerFactory;
        protected readonly JsonSerializerOptions _options;

        public HubSubscriptionManager(TimeSpan keepAlivePeriod, TimeSpan inactivityPeriod, ILoggerFactory loggerFactory, JsonSerializerOptions options)
            : base(keepAlivePeriod, inactivityPeriod == default(TimeSpan) ? TimeSpan.FromMinutes(10) : inactivityPeriod) {
            this._loggerFactory = loggerFactory;
            this._options = options;
        }

        public override M KeepAliveMessage() => new() { Event = HubConstants.KeepAliveEvent };
        public override M CloseMessage() => new() { Event = HubConstants.CloseEvent };

        public override M TopicMessage<P>(IReadOnlyList<string> topicBits, Message<P> msg) {
            ArgumentNullException.ThrowIfNull(msg.Correlation, nameof(msg.Correlation));
            var eventData = new EventData<P>(msg.Correlation, msg.Payload);
            var dataJson = JsonSerializer.Serialize(eventData, _options);
            return new M {
                Event = string.Join(HubConstants.TopicSeparator, topicBits),
                Data = dataJson
            };
        }
    }
}
