using KdSoft.MessageHub.Demo.Services;
using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Mvc;

namespace KdSoft.MessageHub.Demo.Controllers
{
    public class MessageController: HubController<ServerSentEvent, Subscription, Topic>
    {
        public MessageController(TopicManager topicManager, ILogger<MessageController> logger)
            : base(topicManager, logger) {
        }

        [HttpPost]
        public Task<IActionResult> Post(string topic, [FromBody] Message<string> message) {
            return Post<string>(topic, message);
        }
    }
}
