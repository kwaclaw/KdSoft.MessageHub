using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.Tests
{
    public class TestMessageService: HubMessageService<ServerSentEvent, TestSubscription, TestTopic>
    {
        public TestMessageService(TestTopicManager topicManager, ILogger<TestMessageService> logger) : base(topicManager, logger) {
        }
    }
}
