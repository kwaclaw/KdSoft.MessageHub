using System.Text.Json;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub
{
    public abstract class HubSubscriptionManager<M, S>(
        TimeSpan keepAlivePeriod,
        ILoggerFactory loggerFactory,
        JsonSerializerOptions options,
        TimeSpan inactivityPeriod = default,
        bool isAbsoluteTimeout = false
    ): SubscriptionManagerBase<M, S>(keepAlivePeriod, inactivityPeriod, isAbsoluteTimeout)
        where M : ServerSentEvent, new()
        where S : HubSubscription<M>
    {
        protected readonly ILoggerFactory _loggerFactory = loggerFactory;
        protected readonly JsonSerializerOptions _options = options;

        public override M KeepAliveMessage() => new() { Event = HubConstants.KeepAliveEvent };
        public override M CloseMessage() => new() { Event = HubConstants.CloseEvent };

        public override M TopicMessage<P>(IReadOnlyList<string> topicBits, Message<P> msg) {
            var eventData = new EventData<P>(msg.Correlation, msg.Payload);
            var dataJson = JsonSerializer.Serialize(eventData, _options);
            return new M {
                Event = string.Join(HubConstants.TopicSeparator, topicBits),
                Data = dataJson
            };
        }
    }
}
