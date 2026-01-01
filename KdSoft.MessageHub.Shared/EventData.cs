namespace KdSoft.MessageHub.Shared
{
    public class EventData
    {
        public EventData() { }

        public EventData(Correlation correlation) {
            this.Correlation = correlation;
        }

        public Correlation Correlation { get; set; } = new Correlation();
    }

    public class EventData<P>: EventData
    {
        public EventData() { }

        public EventData(Correlation correlation, P? payload = default) : base( correlation) {
            this.Payload = payload;
        }

        public P? Payload { get; set; }
    }
}
