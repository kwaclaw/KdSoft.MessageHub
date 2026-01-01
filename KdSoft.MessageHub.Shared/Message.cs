namespace KdSoft.MessageHub.Shared
{
    public class Message<P> where P : class
    {
        public Correlation? Correlation { get; set; }
        public P? Payload { get; set; }
    }
}
