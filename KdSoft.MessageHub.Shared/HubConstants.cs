namespace KdSoft.MessageHub.Shared
{
    public static class HubConstants
    {
        public const string EventStreamHeaderValue = "text/event-stream";
        public const string TextWildCardHeaderValue = "text/*";
        public const string SubscriberIdEvent = "##setSubscriberId";
        public const string KeepAliveEvent = "##keepAlive";
        public const string CloseEvent = "##close";
        public const string TopicSeparator = "/";
        public const string SubscriberIdHeader = "X-Subscriber-Id";
        public const string RecipientIdHeader = "X-Recipient-Id";
        /// <summary>
        /// Represents the HTTP header name used to specify the inactivity period in requests or responses.
        /// </summary>
        /// <remarks>The header value must be a .NET TimeSpan string and a boolean, separated by a semi-colon.</remarks>
        public const string InactivityPeriodHeader = "X-Inactivity-Period";
        public const string LastEventIdHeader = "Last-Event-ID";
    }
}
