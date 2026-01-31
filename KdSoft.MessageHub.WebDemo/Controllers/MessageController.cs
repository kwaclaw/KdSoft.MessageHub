using KdSoft.MessageHub.WebDemo.Services;
using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Mvc;

namespace KdSoft.MessageHub.WebDemo.Controllers
{
    public class MessageController: HubController<ServerSentEvent, Subscription, Topic>
    {
        public MessageController(TopicManager topicManager, ILogger<MessageController> logger)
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
