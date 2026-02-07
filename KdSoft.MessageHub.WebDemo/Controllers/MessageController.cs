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
        public IActionResult Post(string topic, [FromBody] Message<dynamic> message, [FromQuery] bool exact, [FromQuery] string? subscriberId) {
            return Post<dynamic>(topic, message, exact, subscriberId);
        }

        [HttpPost]
        public Task<IActionResult> Send(string topic, [FromBody] Message<dynamic> message, [FromQuery] bool exact, [FromQuery] string? subscriberId) {
            return Send<dynamic>(topic, message, exact, subscriberId);
        }
    }
}
