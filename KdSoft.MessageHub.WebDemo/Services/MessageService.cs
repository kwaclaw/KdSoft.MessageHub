using KdSoft.MessageHub.Shared;

namespace KdSoft.MessageHub.WebDemo.Services
{
    public class MessageService: HubMessageService<ServerSentEvent, Subscription, Topic>
    {
        readonly Timer _timer;

        public MessageService(TopicManager topicManager, ILogger<MessageService> logger) : base(topicManager, logger) {
            _timer = new Timer(async (state) => {
                var subscribers = await VoidCallAsync("sports/notification/soccer", "Inter won.", false).ConfigureAwait(false);
            }, null, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));
        }
    }
}
