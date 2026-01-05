namespace KdSoft.MessageHub.Shared
{
    public class Message<P>
    {
        public Correlation? Correlation { get; set; }
        public P? Payload { get; set; }
    }
}
