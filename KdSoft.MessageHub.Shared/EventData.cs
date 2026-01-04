namespace KdSoft.MessageHub.Shared
{
    public record struct EventData<P>(Correlation? correlation, P? payload);
}
