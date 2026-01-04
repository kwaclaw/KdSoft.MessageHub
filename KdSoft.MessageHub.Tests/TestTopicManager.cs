using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.Tests
{
    public class TestTopicManager: HubTopicManager<ServerSentEvent, TestSubscription, TestTopic>
    {
        public TestTopicManager(TestSubscriptionManager subscriptionManager) : base(subscriptionManager) {
        }
    }
}
