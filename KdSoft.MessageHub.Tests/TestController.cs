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
        public IActionResult Post(string topic, [FromBody] Message<string> message, [FromQuery] bool exact, [FromQuery] string? subId) {
            return Post<string>(topic, message, exact, subId);
        }

        [HttpPost]
        public Task<IActionResult> Send(string topic, [FromBody] Message<string> message, [FromQuery] bool exact, [FromQuery] string? subId) {
            return Send<string>(topic, message, exact, subId);
        }
    }
}
