namespace KdSoft.MessageHub.Shared
{
    public class Correlation
    {
        /// <summary>
        /// Topic path which identifies the sender of the message.
        /// </summary>
        public string Sender { get; set; } = string.Empty;

        /// <summary>
        /// Identifier that can be used to correlate sent and received messages.
        /// </summary>
        public string Id { get; set; } = string.Empty;
    }
}
