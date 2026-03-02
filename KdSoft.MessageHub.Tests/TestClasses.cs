using System.Threading.Channels;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.Tests
{
    public class TestSubscription: HubSubscription<ServerSentEvent>
    {
        public TestSubscription(string subscriberId, TimeSpan inactivityPeriod, bool isAbsoluteTimeout, ILogger<TestSubscription> logger, Channel<ServerSentEvent>? channel = null) :
            base(subscriberId, inactivityPeriod, isAbsoluteTimeout, 500, logger, channel) {
        }

        public Channel<ServerSentEvent> Channel => _channel;
    }

    public class TestTopic: TopicBase<TestTopic>
    {
    }
}
