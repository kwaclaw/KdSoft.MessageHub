using System.Text.Json;

namespace KdSoft.MessageHub.WebDemo.Services
{
    public class SubscriptionOptions
    {
        public TimeSpan KeepAlivePeriod { get; set; } = TimeSpan.FromSeconds(15);
        public TimeSpan InactivityPeriod { get; set; } = TimeSpan.FromMinutes(2);
        public JsonSerializerOptions JsonOptions { get; set; } = new JsonSerializerOptions {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
        };
    }
}
