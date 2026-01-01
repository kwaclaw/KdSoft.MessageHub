namespace KdSoft.MessageHub.Shared
{
    public class ServerSentEvent
    {
        public string Event { get; set; } = string.Empty;
        public string Id { get; set; } = string.Empty;
        public string Data { get; set; } = string.Empty;
    }
}
