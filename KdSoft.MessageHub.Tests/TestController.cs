using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Mvc;

namespace KdSoft.MessageHub.Tests
{
    public class TestController: HubController<ServerSentEvent, TestSubscription, TestTopic>
    {
        public TestController(TestMessageService messageService)
            : base(messageService) {
        }

        [HttpPost]
        public IActionResult Post(string topic, [FromBody] Message<string> message, [FromQuery] bool exact) {
            return Post<string>(topic, message, exact);
        }

        [HttpPost]
        public Task<IActionResult> Send(string topic, [FromBody] Message<string> message, [FromQuery] bool exact) {
            return Send<string>(topic, message, exact);
        }
    }
}
