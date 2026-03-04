using KdSoft.MessageHub.Shared;
using KdSoft.MessageHub.WebDemo.Services;
using Microsoft.AspNetCore.Mvc;

namespace KdSoft.MessageHub.WebDemo.Controllers
{
    public class MessageController: HubController<ServerSentEvent, Subscription, Topic>
    {
        public MessageController(MessageService messageService)
            : base(messageService) {
        }

        [HttpPost]
        public IActionResult Post(string topic, [FromBody] Message<dynamic> message, [FromQuery] bool exact, [FromQuery] string? recipientId) {
            return Post<dynamic>(topic, message, exact, recipientId);
        }

        [HttpPost]
        public Task<IActionResult> Send(string topic, [FromBody] Message<dynamic> message, [FromQuery] bool exact, [FromQuery] string? recipientId) {
            return Send<dynamic>(topic, message, exact, recipientId);
        }
    }
}
