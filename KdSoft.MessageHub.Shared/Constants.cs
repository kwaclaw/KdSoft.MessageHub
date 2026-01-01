namespace KdSoft.MessageHub.Shared
{
    public static class Constants
    {
        public const string EventStreamHeaderValue = "text/event-stream";
        public const string TextWildCardHeaderValue = "text/*";
        public const string ClientIdEvent = "##setClientId";
        public const string KeepAliveEvent = "##keepAlive";
        public const string CloseEvent = "##close";
    }
}
