using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.Tests
{
    public class TestController: HubController<ServerSentEvent, TestSubscription, TestTopic>
    {
        public TestController(TestTopicManager topicManager, ILogger<TestController> logger)
            : base(topicManager, logger) {
        }

        [HttpPost]
        public IActionResult Post(string topic, [FromBody] Message<string> message) {
            return Post<string>(topic, message);
        }

        [HttpPost]
        public Task<IActionResult >Send(string topic, [FromBody] Message<string> message) {
            return Send<string>(topic, message);
        }
    }
}
