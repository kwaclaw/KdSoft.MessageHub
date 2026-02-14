using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.WebDemo.Services
{
    public class MessageService: HubMessageService<ServerSentEvent, Subscription, Topic>
    {
        public MessageService(TopicManager topicManager, ILogger<MessageService> logger) : base(topicManager, logger) {
            //
        }
    }
}
